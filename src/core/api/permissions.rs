//! Permission catalogue, queries, reset, and entity/auto-type permission CRUD —
//! mirrors `teamspeak-js/src/core/permission.ts` and `src/core/api/{groups,server,channels,clients}.ts`.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::core::command::{build_command_owned, build_command_rows};
use crate::core::helpers;
use crate::core::types::{BatchOptions, GroupAutoUpdateType, PermissionTarget};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

// ---- Permission identifier & value types -----------------------------------

/// Permission identifier: accepts a numeric `permid` or a symbolic `permsid` (aligned with `teamspeak-js` `Permission`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum PermissionKey {
    Id(u32),
    Name(String),
}

impl From<u32> for PermissionKey {
    fn from(id: u32) -> Self {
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
pub fn permission_by_id(id: u32) -> PermissionKey {
    PermissionKey::Id(id)
}

/// Build a permission identifier from a symbolic `permsid` (JS `permissionByName`).
pub fn permission_by_name(name: impl Into<String>) -> PermissionKey {
    PermissionKey::Name(name.into())
}

/// Permission list query options (`*permlist`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PermissionListOptions {
    /// Add `-permsid` so the server returns symbolic `permsid` instead of numeric `permid`.
    pub permsid: bool,
}

/// One permission list row (`*permlist` reply).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PermissionEntry {
    pub permission: PermissionKey,
    pub value: i32,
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
    pub value: i32,
}

impl PermissionValue {
    pub fn new(permission: impl Into<PermissionKey>, value: i32) -> Self {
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
    pub value: i32,
    pub skip: bool,
}

impl ClientPermissionValue {
    pub fn new(permission: impl Into<PermissionKey>, value: i32, skip: bool) -> Self {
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
    pub value: i32,
    pub negated: bool,
    pub skip: bool,
}

impl ServerGroupPermissionValue {
    pub fn new(
        permission: impl Into<PermissionKey>,
        value: i32,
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
    pub id: u32,
    pub name: String,
    pub description: String,
}

/// Permission name to numeric id mapping entry (`permidgetbyname`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PermissionIdMapping {
    pub name: String,
    pub id: u32,
}

/// Effective permission of the current connection (`permget`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct OwnPermission {
    pub id: u32,
    pub name: String,
    pub value: i32,
}

/// Permission assignment location (the `t` / `id1` / `id2` / `p` reported by `permfind` and `permoverview`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum PermissionLocation {
    ServerGroup {
        server_group_id: u64,
        permission_id: u32,
    },
    Client {
        database_id: u64,
        permission_id: u32,
    },
    Channel {
        channel_id: u64,
        permission_id: u32,
    },
    ChannelGroup {
        channel_id: u64,
        channel_group_id: u64,
        permission_id: u32,
    },
    ChannelClient {
        channel_id: u64,
        database_id: u64,
        permission_id: u32,
    },
    Unknown {
        target: i32,
        id1: u64,
        id2: u64,
        permission_id: u32,
    },
}

impl PermissionLocation {
    pub const fn target_code(&self) -> i32 {
        match self {
            Self::ServerGroup { .. } => PermissionTarget::ServerGroup as i32,
            Self::Client { .. } => PermissionTarget::Client as i32,
            Self::Channel { .. } => PermissionTarget::Channel as i32,
            Self::ChannelGroup { .. } => PermissionTarget::ChannelGroup as i32,
            Self::ChannelClient { .. } => PermissionTarget::ChannelClient as i32,
            Self::Unknown { target, .. } => *target,
        }
    }

    pub const fn permission_id(&self) -> u32 {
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
    pub value: i32,
    pub negated: bool,
    pub skip: bool,
}

// ---- Wire encoding & row parsing helpers -----------------------------------

fn parse_u32_id(raw: &str) -> u32 {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return 0;
    }
    raw.parse::<u32>().unwrap_or(0)
}

fn bool_str(value: bool) -> String {
    if value { "1" } else { "0" }.to_string()
}

pub(crate) fn encode_permission_param(key: &PermissionKey) -> Result<(String, String), Error> {
    match key {
        PermissionKey::Name(name) => {
            if name.is_empty() {
                return Err(Error::Teamspeak("a permission name cannot be empty".into()));
            }
            Ok(("permsid".into(), name.clone()))
        }
        PermissionKey::Id(id) => {
            if *id == 0 {
                return Err(Error::Teamspeak("a permission id must be above 0".into()));
            }
            Ok(("permid".into(), id.to_string()))
        }
    }
}

pub(crate) fn parse_permission_entry(row: &HashMap<String, String>) -> PermissionEntry {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let permsid = get("permsid");
    let permission = if permsid.is_empty() {
        PermissionKey::Id(parse_u32_id(get("permid")))
    } else {
        PermissionKey::Name(permsid.to_string())
    };
    PermissionEntry {
        permission,
        value: helpers::parse_i10(get("permvalue")),
        negated: helpers::parse_i10(get("permnegated")) != 0,
        skip: helpers::parse_i10(get("permskip")) != 0,
    }
}

pub(crate) fn parse_permission_list(rows: &[HashMap<String, String>]) -> Vec<PermissionInfo> {
    rows.iter()
        .filter(|row| row.contains_key("permname"))
        .enumerate()
        .map(|(index, row)| {
            let id = match row.get("permid") {
                Some(raw) => parse_u32_id(raw),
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

pub(crate) fn parse_permission_location(row: &HashMap<String, String>) -> PermissionLocation {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let permission_id = parse_u32_id(get("p"));
    let id1 = helpers::parse_u64(get("id1"));
    let id2 = helpers::parse_u64(get("id2"));
    let target = helpers::parse_i10(get("t"));
    match PermissionTarget::from_code(target) {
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

pub(crate) fn parse_permission_overview_entry(
    row: &HashMap<String, String>,
) -> PermissionOverviewEntry {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    PermissionOverviewEntry {
        location: parse_permission_location(row),
        value: helpers::parse_i10(get("v")),
        negated: helpers::parse_i10(get("n")) != 0,
        skip: helpers::parse_i10(get("s")) != 0,
    }
}

pub(crate) fn parse_own_permission(row: &HashMap<String, String>) -> Result<OwnPermission, Error> {
    let raw_val = row
        .get("permvalue")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("permget")))?;
    Ok(OwnPermission {
        id: parse_u32_id(row.get("permid").map(String::as_str).unwrap_or("")),
        name: row.get("permsid").cloned().unwrap_or_default(),
        value: helpers::parse_i10(raw_val),
    })
}

async fn query_list_1281(
    client: &Client,
    cmd: &str,
) -> Result<Vec<HashMap<String, String>>, Error> {
    match client
        .exec_command_with_response(cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => Ok(rows),
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

fn push_list_permsid(params: &mut Vec<(String, String)>, options: PermissionListOptions) {
    if options.permsid {
        params.push(("-permsid".into(), String::new()));
    }
}

// ---- Global permission queries & reset -------------------------------------

/// List the full server permission catalog (`permissionlist`); when the voice protocol omits `permid`, number entries 1-based after filtering group markers; 1281 returns an empty list.
pub async fn list_permissions(client: &Client) -> Result<Vec<PermissionInfo>, Error> {
    let rows = query_list_1281(client, "permissionlist").await?;
    Ok(parse_permission_list(&rows))
}

pub(crate) fn build_get_permission_id_by_name_command(name: &str) -> Result<String, Error> {
    if name.is_empty() {
        return Err(Error::Teamspeak("a permission name cannot be empty".into()));
    }
    Ok(build_command_owned(
        "permidgetbyname",
        &[("permsid".into(), name.to_string())],
    ))
}

/// Resolve one permission ID by symbolic name (`permidgetbyname`); returns `Ok(None)` when the server sends no row, and errors when the row lacks `permid`.
pub async fn get_permission_id_by_name(client: &Client, name: &str) -> Result<Option<u32>, Error> {
    let cmd = build_get_permission_id_by_name_command(name)?;
    let rows = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let raw_id = first
        .get("permid")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("permidgetbyname")))?;
    Ok(Some(parse_u32_id(raw_id)))
}

pub(crate) fn build_get_permission_ids_by_name_command<S: AsRef<str>>(
    names: &[S],
) -> Result<Option<String>, Error> {
    if names.is_empty() {
        return Ok(None);
    }
    let mut rows = Vec::with_capacity(names.len());
    for name in names {
        let s = name.as_ref();
        if s.trim().is_empty() {
            return Err(Error::Teamspeak("a permission name cannot be empty".into()));
        }
        rows.push(vec![("permsid".into(), s.to_string())]);
    }
    Ok(build_command_rows("permidgetbyname", &[], &rows))
}

pub(crate) fn parse_permission_id_mappings(
    rows: &[HashMap<String, String>],
) -> Vec<PermissionIdMapping> {
    rows.iter()
        .filter_map(|row| {
            let name = row.get("permsid").filter(|raw| !raw.trim().is_empty())?;
            let id = row
                .get("permid")
                .map(|raw| parse_u32_id(raw))
                .filter(|&id| id > 0)?;
            Some(PermissionIdMapping {
                name: name.clone(),
                id,
            })
        })
        .collect()
}

/// Resolve several permission IDs by symbolic name (`permidgetbyname` with multiple `|`-encoded rows); an empty list returns an empty list without sending.
pub async fn get_permission_ids_by_name<S: AsRef<str>>(
    client: &Client,
    names: &[S],
) -> Result<Vec<PermissionIdMapping>, Error> {
    let Some(cmd) = build_get_permission_ids_by_name_command(names)? else {
        return Ok(Vec::new());
    };
    let rows = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    Ok(parse_permission_id_mappings(&rows))
}

pub(crate) fn build_find_permission_command(key: &PermissionKey) -> Result<String, Error> {
    let param = encode_permission_param(key)?;
    Ok(build_command_owned("permfind", &[param]))
}

/// Find every server location where a permission is assigned (`permfind`); 1281 returns an empty list.
pub async fn find_permission(
    client: &Client,
    permission: impl Into<PermissionKey>,
) -> Result<Vec<PermissionLocation>, Error> {
    let key = permission.into();
    let cmd = build_find_permission_command(&key)?;
    let rows = query_list_1281(client, &cmd).await?;
    Ok(rows.iter().map(parse_permission_location).collect())
}

pub(crate) fn build_get_own_permission_command(key: &PermissionKey) -> Result<String, Error> {
    let param = encode_permission_param(key)?;
    Ok(build_command_owned("permget", &[param]))
}

/// Query the final effective value of one permission for the current connection (`permget`).
pub async fn get_own_permission(
    client: &Client,
    permission: impl Into<PermissionKey>,
) -> Result<OwnPermission, Error> {
    let key = permission.into();
    let cmd = build_get_own_permission_command(&key)?;
    let rows = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let first = rows
        .first()
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("permget")))?;
    parse_own_permission(first)
}

/// Split a batch `permget` request into at most two commands by `permsid` and `permid` to avoid TS6 reply mix-ups when both are used.
pub(crate) fn build_get_own_permissions_batches(
    permissions: &[PermissionKey],
) -> Result<Vec<(Vec<usize>, String)>, Error> {
    if permissions.is_empty() {
        return Ok(Vec::new());
    }
    let encoded: Vec<(String, String)> = permissions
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

    let mut batches = Vec::new();
    for indexes in [by_name_idx, by_id_idx] {
        if indexes.is_empty() {
            continue;
        }
        let rows: Vec<Vec<(String, String)>> =
            indexes.iter().map(|&i| vec![encoded[i].clone()]).collect();
        if let Some(cmd) = build_command_rows("permget", &[], &rows) {
            batches.push((indexes, cmd));
        }
    }
    Ok(batches)
}

/// Batch-query effective values for several permissions of the current connection (`permget`), returned in input order;
/// mixed names and IDs are split into two commands to work around the TS6 server defect, and an empty list sends nothing.
pub async fn get_own_permissions(
    client: &Client,
    permissions: &[PermissionKey],
) -> Result<Vec<OwnPermission>, Error> {
    let batches = build_get_own_permissions_batches(permissions)?;
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let mut slots: Vec<Option<OwnPermission>> = vec![None; permissions.len()];
    for (indexes, cmd) in batches {
        let rows = client
            .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
            .await?;
        if rows.len() != indexes.len() {
            return Err(Error::NoData(
                crate::core::errors::NoDataError::with_message(
                    "permget",
                    format!(
                        "permget answered {} of {} permissions",
                        rows.len(),
                        indexes.len()
                    ),
                ),
            ));
        }
        for (idx, row) in indexes.into_iter().zip(rows.iter()) {
            slots[idx] = Some(parse_own_permission(row)?);
        }
    }
    slots
        .into_iter()
        .map(|slot| {
            slot.ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("permget")))
        })
        .collect()
}

pub(crate) fn build_get_permission_overview_command(channel_id: u64, client_db_id: u64) -> String {
    build_command_owned(
        "permoverview",
        &[
            ("cid".into(), channel_id.to_string()),
            ("cldbid".into(), client_db_id.to_string()),
            ("permid".into(), "0".into()),
        ],
    )
}

/// Query every effective permission detail for a client in a channel (`permoverview`, always `permid=0`); 1281 returns an empty list.
pub async fn get_permission_overview(
    client: &Client,
    channel_id: u64,
    client_db_id: u64,
) -> Result<Vec<PermissionOverviewEntry>, Error> {
    let cmd = build_get_permission_overview_command(channel_id, client_db_id);
    let rows = query_list_1281(client, &cmd).await?;
    Ok(rows.iter().map(parse_permission_overview_entry).collect())
}

pub(crate) fn parse_permreset_token(rows: &[HashMap<String, String>]) -> Result<String, Error> {
    rows.iter()
        .find_map(|row| row.get("token").filter(|v| !v.is_empty()).cloned())
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("permreset")))
}

/// Reset the virtual server permission system to defaults (`permreset`) and return the new initial admin privilege key `token`.
pub async fn reset_permissions(client: &Client) -> Result<String, Error> {
    let rows = client
        .exec_command_with_response("permreset", CMD_TIMEOUT_MS)
        .await?;
    parse_permreset_token(&rows)
}

// ---- ServerGroup permissions -----------------------------------------------

pub(crate) fn build_list_server_group_permissions_command(
    group_id: u64,
    options: PermissionListOptions,
) -> String {
    let mut params = vec![("sgid".into(), group_id.to_string())];
    push_list_permsid(&mut params, options);
    build_command_owned("servergrouppermlist", &params)
}

/// List permissions assigned to a server group (`servergrouppermlist`, supports `-permsid`); 1281 returns an empty list.
pub async fn list_server_group_permissions(
    client: &Client,
    group_id: u64,
    options: PermissionListOptions,
) -> Result<Vec<PermissionEntry>, Error> {
    let cmd = build_list_server_group_permissions_command(group_id, options);
    let rows = query_list_1281(client, &cmd).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

pub(crate) fn build_add_server_group_permission_command(
    group_id: u64,
    key: &PermissionKey,
    value: i32,
    options: ServerGroupPermissionOptions,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "servergroupaddperm",
        &[
            ("sgid".into(), group_id.to_string()),
            perm,
            ("permvalue".into(), value.to_string()),
            ("permnegated".into(), bool_str(options.negated)),
            ("permskip".into(), bool_str(options.skip)),
        ],
    ))
}

/// Set one permission on a server group (`servergroupaddperm`).
pub async fn add_server_group_permission(
    client: &Client,
    group_id: u64,
    permission: impl Into<PermissionKey>,
    value: i32,
    options: ServerGroupPermissionOptions,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_add_server_group_permission_command(group_id, &key, value, options)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

fn encode_server_group_perm_rows(
    permissions: &[ServerGroupPermissionValue],
) -> Result<Vec<Vec<(String, String)>>, Error> {
    permissions
        .iter()
        .map(|entry| {
            let perm = encode_permission_param(&entry.permission)?;
            Ok(vec![
                perm,
                ("permvalue".into(), entry.value.to_string()),
                ("permnegated".into(), bool_str(entry.negated)),
                ("permskip".into(), bool_str(entry.skip)),
            ])
        })
        .collect()
}

fn encode_del_perm_rows(
    permissions: &[PermissionKey],
) -> Result<Vec<Vec<(String, String)>>, Error> {
    permissions
        .iter()
        .map(|key| Ok(vec![encode_permission_param(key)?]))
        .collect()
}

fn encode_value_perm_rows(
    permissions: &[PermissionValue],
) -> Result<Vec<Vec<(String, String)>>, Error> {
    permissions
        .iter()
        .map(|entry| {
            let perm = encode_permission_param(&entry.permission)?;
            Ok(vec![perm, ("permvalue".into(), entry.value.to_string())])
        })
        .collect()
}

pub(crate) fn build_add_server_group_permissions_command(
    group_id: u64,
    permissions: &[ServerGroupPermissionValue],
    options: BatchOptions,
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_server_group_perm_rows(permissions)?;
    let mut common = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("sgid".into(), group_id.to_string()));
    Ok(build_command_rows("servergroupaddperm", &common, &rows))
}

/// Set several permissions on a server group (`servergroupaddperm`, supports `-continueonerror`); an empty list sends nothing.
pub async fn add_server_group_permissions(
    client: &Client,
    group_id: u64,
    permissions: &[ServerGroupPermissionValue],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_add_server_group_permissions_command(group_id, permissions, options)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_server_group_permission_command(
    group_id: u64,
    key: &PermissionKey,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "servergroupdelperm",
        &[("sgid".into(), group_id.to_string()), perm],
    ))
}

/// Remove one permission from a server group (`servergroupdelperm`).
pub async fn delete_server_group_permission(
    client: &Client,
    group_id: u64,
    permission: impl Into<PermissionKey>,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_delete_server_group_permission_command(group_id, &key)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_server_group_permissions_command(
    group_id: u64,
    permissions: &[PermissionKey],
    options: BatchOptions,
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_del_perm_rows(permissions)?;
    let mut common = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("sgid".into(), group_id.to_string()));
    Ok(build_command_rows("servergroupdelperm", &common, &rows))
}

/// Remove several permissions from a server group (`servergroupdelperm`, supports `-continueonerror`); an empty list sends nothing.
pub async fn delete_server_group_permissions(
    client: &Client,
    group_id: u64,
    permissions: &[PermissionKey],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_delete_server_group_permissions_command(group_id, permissions, options)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- ServerGroup Auto ByType permissions -----------------------------------

pub(crate) fn build_add_server_group_permission_by_type_command(
    group_type: GroupAutoUpdateType,
    key: &PermissionKey,
    value: i32,
    options: ServerGroupPermissionOptions,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "servergroupautoaddperm",
        &[
            ("sgtype".into(), (group_type as i32).to_string()),
            perm,
            ("permvalue".into(), value.to_string()),
            ("permnegated".into(), bool_str(options.negated)),
            ("permskip".into(), bool_str(options.skip)),
        ],
    ))
}

/// Set one server group permission by auto-update group type (`sgtype`) (`servergroupautoaddperm`).
pub async fn add_server_group_permission_by_type(
    client: &Client,
    group_type: GroupAutoUpdateType,
    permission: impl Into<PermissionKey>,
    value: i32,
    options: ServerGroupPermissionOptions,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_add_server_group_permission_by_type_command(group_type, &key, value, options)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_add_server_group_permissions_by_type_command(
    group_type: GroupAutoUpdateType,
    permissions: &[ServerGroupPermissionValue],
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_server_group_perm_rows(permissions)?;
    let common = vec![("sgtype".into(), (group_type as i32).to_string())];
    Ok(build_command_rows("servergroupautoaddperm", &common, &rows))
}

/// Set several server group permissions by auto-update group type (`sgtype`) (`servergroupautoaddperm`); an empty list sends nothing.
pub async fn add_server_group_permissions_by_type(
    client: &Client,
    group_type: GroupAutoUpdateType,
    permissions: &[ServerGroupPermissionValue],
) -> Result<(), Error> {
    let Some(cmd) = build_add_server_group_permissions_by_type_command(group_type, permissions)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_server_group_permission_by_type_command(
    group_type: GroupAutoUpdateType,
    key: &PermissionKey,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "servergroupautodelperm",
        &[("sgtype".into(), (group_type as i32).to_string()), perm],
    ))
}

/// Remove one server group permission by auto-update group type (`sgtype`) (`servergroupautodelperm`).
pub async fn delete_server_group_permission_by_type(
    client: &Client,
    group_type: GroupAutoUpdateType,
    permission: impl Into<PermissionKey>,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_delete_server_group_permission_by_type_command(group_type, &key)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_server_group_permissions_by_type_command(
    group_type: GroupAutoUpdateType,
    permissions: &[PermissionKey],
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_del_perm_rows(permissions)?;
    let common = vec![("sgtype".into(), (group_type as i32).to_string())];
    Ok(build_command_rows("servergroupautodelperm", &common, &rows))
}

/// Remove several server group permissions by auto-update group type (`sgtype`) (`servergroupautodelperm`); an empty list sends nothing.
pub async fn delete_server_group_permissions_by_type(
    client: &Client,
    group_type: GroupAutoUpdateType,
    permissions: &[PermissionKey],
) -> Result<(), Error> {
    let Some(cmd) = build_delete_server_group_permissions_by_type_command(group_type, permissions)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- ChannelGroup permissions ----------------------------------------------

pub(crate) fn build_list_channel_group_permissions_command(
    group_id: u64,
    options: PermissionListOptions,
) -> String {
    let mut params = vec![("cgid".into(), group_id.to_string())];
    push_list_permsid(&mut params, options);
    build_command_owned("channelgrouppermlist", &params)
}

/// List permissions assigned to a channel group (`channelgrouppermlist`, supports `-permsid`); 1281 returns an empty list.
pub async fn list_channel_group_permissions(
    client: &Client,
    group_id: u64,
    options: PermissionListOptions,
) -> Result<Vec<PermissionEntry>, Error> {
    let cmd = build_list_channel_group_permissions_command(group_id, options);
    let rows = query_list_1281(client, &cmd).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

pub(crate) fn build_add_channel_group_permission_command(
    group_id: u64,
    key: &PermissionKey,
    value: i32,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "channelgroupaddperm",
        &[
            ("cgid".into(), group_id.to_string()),
            perm,
            ("permvalue".into(), value.to_string()),
        ],
    ))
}

/// Set one permission on a channel group (`channelgroupaddperm`).
pub async fn add_channel_group_permission(
    client: &Client,
    group_id: u64,
    permission: impl Into<PermissionKey>,
    value: i32,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_add_channel_group_permission_command(group_id, &key, value)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_add_channel_group_permissions_command(
    group_id: u64,
    permissions: &[PermissionValue],
    options: BatchOptions,
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_value_perm_rows(permissions)?;
    let mut common = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("cgid".into(), group_id.to_string()));
    Ok(build_command_rows("channelgroupaddperm", &common, &rows))
}

/// Set several permissions on a channel group (`channelgroupaddperm`, supports `-continueonerror`); an empty list sends nothing.
pub async fn add_channel_group_permissions(
    client: &Client,
    group_id: u64,
    permissions: &[PermissionValue],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_add_channel_group_permissions_command(group_id, permissions, options)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_channel_group_permission_command(
    group_id: u64,
    key: &PermissionKey,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "channelgroupdelperm",
        &[("cgid".into(), group_id.to_string()), perm],
    ))
}

/// Remove one permission from a channel group (`channelgroupdelperm`).
pub async fn delete_channel_group_permission(
    client: &Client,
    group_id: u64,
    permission: impl Into<PermissionKey>,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_delete_channel_group_permission_command(group_id, &key)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_channel_group_permissions_command(
    group_id: u64,
    permissions: &[PermissionKey],
    options: BatchOptions,
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_del_perm_rows(permissions)?;
    let mut common = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("cgid".into(), group_id.to_string()));
    Ok(build_command_rows("channelgroupdelperm", &common, &rows))
}

/// Remove several permissions from a channel group (`channelgroupdelperm`, supports `-continueonerror`); an empty list sends nothing.
pub async fn delete_channel_group_permissions(
    client: &Client,
    group_id: u64,
    permissions: &[PermissionKey],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_delete_channel_group_permissions_command(group_id, permissions, options)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- Channel permissions ---------------------------------------------------

pub(crate) fn build_list_channel_permissions_command(
    channel_id: u64,
    options: PermissionListOptions,
) -> String {
    let mut params = vec![("cid".into(), channel_id.to_string())];
    push_list_permsid(&mut params, options);
    build_command_owned("channelpermlist", &params)
}

/// List permissions set directly on a channel (`channelpermlist`, supports `-permsid`); 1281 returns an empty list.
pub async fn list_channel_permissions(
    client: &Client,
    channel_id: u64,
    options: PermissionListOptions,
) -> Result<Vec<PermissionEntry>, Error> {
    let cmd = build_list_channel_permissions_command(channel_id, options);
    let rows = query_list_1281(client, &cmd).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

pub(crate) fn build_add_channel_permission_command(
    channel_id: u64,
    key: &PermissionKey,
    value: i32,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "channeladdperm",
        &[
            ("cid".into(), channel_id.to_string()),
            perm,
            ("permvalue".into(), value.to_string()),
        ],
    ))
}

/// Set one permission on a channel (`channeladdperm`).
pub async fn add_channel_permission(
    client: &Client,
    channel_id: u64,
    permission: impl Into<PermissionKey>,
    value: i32,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_add_channel_permission_command(channel_id, &key, value)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_add_channel_permissions_command(
    channel_id: u64,
    permissions: &[PermissionValue],
    options: BatchOptions,
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_value_perm_rows(permissions)?;
    let mut common = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("cid".into(), channel_id.to_string()));
    Ok(build_command_rows("channeladdperm", &common, &rows))
}

/// Set several permissions on a channel (`channeladdperm`, supports `-continueonerror`); an empty list sends nothing.
pub async fn add_channel_permissions(
    client: &Client,
    channel_id: u64,
    permissions: &[PermissionValue],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_add_channel_permissions_command(channel_id, permissions, options)? else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_channel_permission_command(
    channel_id: u64,
    key: &PermissionKey,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "channeldelperm",
        &[("cid".into(), channel_id.to_string()), perm],
    ))
}

/// Remove one permission from a channel (`channeldelperm`).
pub async fn delete_channel_permission(
    client: &Client,
    channel_id: u64,
    permission: impl Into<PermissionKey>,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_delete_channel_permission_command(channel_id, &key)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_channel_permissions_command(
    channel_id: u64,
    permissions: &[PermissionKey],
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_del_perm_rows(permissions)?;
    let common = vec![("cid".into(), channel_id.to_string())];
    Ok(build_command_rows("channeldelperm", &common, &rows))
}

/// Remove several permissions from a channel (`channeldelperm`); an empty list sends nothing.
pub async fn delete_channel_permissions(
    client: &Client,
    channel_id: u64,
    permissions: &[PermissionKey],
) -> Result<(), Error> {
    let Some(cmd) = build_delete_channel_permissions_command(channel_id, permissions)? else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- Client permissions ----------------------------------------------------

pub(crate) fn build_list_client_permissions_command(
    client_db_id: u64,
    options: PermissionListOptions,
) -> String {
    let mut params = vec![("cldbid".into(), client_db_id.to_string())];
    push_list_permsid(&mut params, options);
    build_command_owned("clientpermlist", &params)
}

/// List global permissions set directly on a client (`clientpermlist`, supports `-permsid`); 1281 returns an empty list.
pub async fn list_client_permissions(
    client: &Client,
    client_db_id: u64,
    options: PermissionListOptions,
) -> Result<Vec<PermissionEntry>, Error> {
    let cmd = build_list_client_permissions_command(client_db_id, options);
    let rows = query_list_1281(client, &cmd).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

pub(crate) fn build_add_client_permission_command(
    client_db_id: u64,
    key: &PermissionKey,
    value: i32,
    options: ClientPermissionOptions,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "clientaddperm",
        &[
            ("cldbid".into(), client_db_id.to_string()),
            perm,
            ("permvalue".into(), value.to_string()),
            ("permskip".into(), bool_str(options.skip)),
        ],
    ))
}

/// Set one global permission on a client (`clientaddperm`, always sends `permskip`).
pub async fn add_client_permission(
    client: &Client,
    client_db_id: u64,
    permission: impl Into<PermissionKey>,
    value: i32,
    options: ClientPermissionOptions,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_add_client_permission_command(client_db_id, &key, value, options)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_add_client_permissions_command(
    client_db_id: u64,
    permissions: &[ClientPermissionValue],
    options: BatchOptions,
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows: Vec<Vec<(String, String)>> = permissions
        .iter()
        .map(|entry| {
            let perm = encode_permission_param(&entry.permission)?;
            Ok(vec![
                perm,
                ("permvalue".into(), entry.value.to_string()),
                ("permskip".into(), bool_str(entry.skip)),
            ])
        })
        .collect::<Result<_, Error>>()?;
    let mut common = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("cldbid".into(), client_db_id.to_string()));
    Ok(build_command_rows("clientaddperm", &common, &rows))
}

/// Set several global permissions on a client (`clientaddperm`, supports `-continueonerror`); an empty list sends nothing.
pub async fn add_client_permissions(
    client: &Client,
    client_db_id: u64,
    permissions: &[ClientPermissionValue],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_add_client_permissions_command(client_db_id, permissions, options)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_client_permission_command(
    client_db_id: u64,
    key: &PermissionKey,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "clientdelperm",
        &[("cldbid".into(), client_db_id.to_string()), perm],
    ))
}

/// Remove one global permission from a client (`clientdelperm`).
pub async fn delete_client_permission(
    client: &Client,
    client_db_id: u64,
    permission: impl Into<PermissionKey>,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_delete_client_permission_command(client_db_id, &key)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_client_permissions_command(
    client_db_id: u64,
    permissions: &[PermissionKey],
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_del_perm_rows(permissions)?;
    let common = vec![("cldbid".into(), client_db_id.to_string())];
    Ok(build_command_rows("clientdelperm", &common, &rows))
}

/// Remove several global permissions from a client (`clientdelperm`); an empty list sends nothing.
pub async fn delete_client_permissions(
    client: &Client,
    client_db_id: u64,
    permissions: &[PermissionKey],
) -> Result<(), Error> {
    let Some(cmd) = build_delete_client_permissions_command(client_db_id, permissions)? else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

// ---- ChannelClient permissions ---------------------------------------------

pub(crate) fn build_list_channel_client_permissions_command(
    channel_id: u64,
    client_db_id: u64,
    options: PermissionListOptions,
) -> String {
    let mut params = vec![
        ("cid".into(), channel_id.to_string()),
        ("cldbid".into(), client_db_id.to_string()),
    ];
    push_list_permsid(&mut params, options);
    build_command_owned("channelclientpermlist", &params)
}

/// List a client's permissions in one channel (`channelclientpermlist`, supports `-permsid`); 1281 returns an empty list.
pub async fn list_channel_client_permissions(
    client: &Client,
    channel_id: u64,
    client_db_id: u64,
    options: PermissionListOptions,
) -> Result<Vec<PermissionEntry>, Error> {
    let cmd = build_list_channel_client_permissions_command(channel_id, client_db_id, options);
    let rows = query_list_1281(client, &cmd).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

pub(crate) fn build_add_channel_client_permission_command(
    channel_id: u64,
    client_db_id: u64,
    key: &PermissionKey,
    value: i32,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "channelclientaddperm",
        &[
            ("cid".into(), channel_id.to_string()),
            ("cldbid".into(), client_db_id.to_string()),
            perm,
            ("permvalue".into(), value.to_string()),
        ],
    ))
}

/// Set one permission for a client in one channel (`channelclientaddperm`).
pub async fn add_channel_client_permission(
    client: &Client,
    channel_id: u64,
    client_db_id: u64,
    permission: impl Into<PermissionKey>,
    value: i32,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_add_channel_client_permission_command(channel_id, client_db_id, &key, value)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_add_channel_client_permissions_command(
    channel_id: u64,
    client_db_id: u64,
    permissions: &[PermissionValue],
    options: BatchOptions,
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_value_perm_rows(permissions)?;
    let mut common = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("cid".into(), channel_id.to_string()));
    common.push(("cldbid".into(), client_db_id.to_string()));
    Ok(build_command_rows("channelclientaddperm", &common, &rows))
}

/// Set several permissions for a client in one channel (`channelclientaddperm`, supports `-continueonerror`); an empty list sends nothing.
pub async fn add_channel_client_permissions(
    client: &Client,
    channel_id: u64,
    client_db_id: u64,
    permissions: &[PermissionValue],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_add_channel_client_permissions_command(
        channel_id,
        client_db_id,
        permissions,
        options,
    )?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_channel_client_permission_command(
    channel_id: u64,
    client_db_id: u64,
    key: &PermissionKey,
) -> Result<String, Error> {
    let perm = encode_permission_param(key)?;
    Ok(build_command_owned(
        "channelclientdelperm",
        &[
            ("cid".into(), channel_id.to_string()),
            ("cldbid".into(), client_db_id.to_string()),
            perm,
        ],
    ))
}

/// Remove one permission for a client in one channel (`channelclientdelperm`).
pub async fn delete_channel_client_permission(
    client: &Client,
    channel_id: u64,
    client_db_id: u64,
    permission: impl Into<PermissionKey>,
) -> Result<(), Error> {
    let key = permission.into();
    let cmd = build_delete_channel_client_permission_command(channel_id, client_db_id, &key)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_channel_client_permissions_command(
    channel_id: u64,
    client_db_id: u64,
    permissions: &[PermissionKey],
) -> Result<Option<String>, Error> {
    if permissions.is_empty() {
        return Ok(None);
    }
    let rows = encode_del_perm_rows(permissions)?;
    let common = vec![
        ("cid".into(), channel_id.to_string()),
        ("cldbid".into(), client_db_id.to_string()),
    ];
    Ok(build_command_rows("channelclientdelperm", &common, &rows))
}

/// Remove several permissions for a client in one channel (`channelclientdelperm`); an empty list sends nothing.
pub async fn delete_channel_client_permissions(
    client: &Client,
    channel_id: u64,
    client_db_id: u64,
    permissions: &[PermissionKey],
) -> Result<(), Error> {
    let Some(cmd) =
        build_delete_channel_client_permissions_command(channel_id, client_db_id, permissions)?
    else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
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
            encode_permission_param(&PermissionKey::Id(86)).unwrap(),
            ("permid".into(), "86".into())
        );
        assert_eq!(
            encode_permission_param(&PermissionKey::Name("i_icon_id".into())).unwrap(),
            ("permsid".into(), "i_icon_id".into())
        );
        assert!(encode_permission_param(&PermissionKey::Id(0)).is_err());
        assert!(encode_permission_param(&PermissionKey::Name(String::new())).is_err());
    }

    #[test]
    fn parse_permission_entries_catalogue_locations_and_overview() {
        let e1 = parse_permission_entry(&row(&[
            ("permid", "86"),
            ("permvalue", "50"),
            ("permnegated", "0"),
            ("permskip", "1"),
        ]));
        assert_eq!(
            e1,
            PermissionEntry {
                permission: PermissionKey::Id(86),
                value: 50,
                negated: false,
                skip: true,
            }
        );

        let e2 = parse_permission_entry(&row(&[("permsid", "i_icon_id"), ("permvalue", "-1")]));
        assert_eq!(
            e2,
            PermissionEntry {
                permission: PermissionKey::Name("i_icon_id".into()),
                value: -1,
                negated: false,
                skip: false,
            }
        );

        // Voice protocol permissionlist omits `permid` and interleaves group markers.
        let voice_list = parse_permission_list(&[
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
        ]);
        assert_eq!(
            voice_list,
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

        // ServerQuery permissionlist carries explicit `permid`.
        let sq_list = parse_permission_list(&[
            row(&[("permid", "1"), ("permname", "a"), ("permdesc", "")]),
            row(&[("permid", "32769"), ("permname", "b"), ("permdesc", "")]),
        ]);
        assert_eq!(
            sq_list.iter().map(|p| p.id).collect::<Vec<_>>(),
            vec![1, 32769]
        );

        // Location targets 0..=4 plus unknown target pass-through.
        assert_eq!(
            parse_permission_location(&row(&[("t", "0"), ("id1", "8"), ("id2", "0"), ("p", "25")])),
            PermissionLocation::ServerGroup {
                server_group_id: 8,
                permission_id: 25,
            }
        );
        assert_eq!(
            parse_permission_location(&row(&[("t", "1"), ("id1", "3"), ("id2", "0"), ("p", "25")])),
            PermissionLocation::Client {
                database_id: 3,
                permission_id: 25,
            }
        );
        assert_eq!(
            parse_permission_location(&row(&[("t", "2"), ("id1", "4"), ("id2", "0"), ("p", "25")])),
            PermissionLocation::Channel {
                channel_id: 4,
                permission_id: 25,
            }
        );
        assert_eq!(
            parse_permission_location(&row(&[("t", "3"), ("id1", "4"), ("id2", "9"), ("p", "1")])),
            PermissionLocation::ChannelGroup {
                channel_id: 4,
                channel_group_id: 9,
                permission_id: 1,
            }
        );
        assert_eq!(
            parse_permission_location(&row(&[("t", "4"), ("id1", "4"), ("id2", "7"), ("p", "1")])),
            PermissionLocation::ChannelClient {
                channel_id: 4,
                database_id: 7,
                permission_id: 1,
            }
        );
        assert_eq!(
            parse_permission_location(&row(&[("t", "99"), ("id1", "1"), ("id2", "2"), ("p", "1")])),
            PermissionLocation::Unknown {
                target: 99,
                id1: 1,
                id2: 2,
                permission_id: 1,
            }
        );

        let ov = parse_permission_overview_entry(&row(&[
            ("t", "0"),
            ("id1", "8"),
            ("id2", "0"),
            ("p", "25"),
            ("v", "1"),
            ("n", "0"),
            ("s", "1"),
        ]));
        assert_eq!(
            ov,
            PermissionOverviewEntry {
                location: PermissionLocation::ServerGroup {
                    server_group_id: 8,
                    permission_id: 25,
                },
                value: 1,
                negated: false,
                skip: true,
            }
        );
        assert_eq!(
            build_get_permission_overview_command(1, 3),
            "permoverview cid=1 cldbid=3 permid=0"
        );
    }

    #[test]
    fn permget_mixed_split_permidgetbyname_and_permreset_encoding() {
        assert_eq!(
            build_get_permission_id_by_name_command("i_client_talk_power").unwrap(),
            "permidgetbyname permsid=i_client_talk_power"
        );
        assert!(build_get_permission_id_by_name_command("").is_err());

        assert_eq!(
            build_get_permission_ids_by_name_command::<&str>(&[]).unwrap(),
            None
        );
        assert_eq!(
            build_get_permission_ids_by_name_command(&[
                "i_client_talk_power",
                "i_client_poke_power",
            ])
            .unwrap()
            .as_deref(),
            Some("permidgetbyname permsid=i_client_talk_power|permsid=i_client_poke_power")
        );
        assert!(build_get_permission_ids_by_name_command(&["ok", ""]).is_err());
        assert!(build_get_permission_ids_by_name_command(&["ok", "   "]).is_err());
        assert_eq!(
            parse_permission_id_mappings(&[
                row(&[("permsid", "i_client_talk_power"), ("permid", "204")]),
                row(&[("permsid", "i_client_poke_power"), ("permid", "205")]),
                row(&[("permsid", " untrimmed_perm "), ("permid", "209")]),
                row(&[("permsid", ""), ("permid", "206")]),
                row(&[("permsid", "   "), ("permid", "207")]),
                row(&[("permsid", "zero_perm"), ("permid", "0")]),
                row(&[("permsid", "plus_perm"), ("permid", "+5")]),
                row(&[("permsid", "padded_perm"), ("permid", " 208 ")]),
                row(&[("permsid", "bad_perm"), ("permid", "abc")]),
                row(&[("permsid", "missing_perm")]),
            ]),
            vec![
                PermissionIdMapping {
                    name: "i_client_talk_power".into(),
                    id: 204,
                },
                PermissionIdMapping {
                    name: "i_client_poke_power".into(),
                    id: 205,
                },
                PermissionIdMapping {
                    name: " untrimmed_perm ".into(),
                    id: 209,
                },
            ]
        );

        assert_eq!(
            build_get_own_permission_command(&PermissionKey::from("i_client_move_power")).unwrap(),
            "permget permsid=i_client_move_power"
        );
        assert_eq!(
            build_get_own_permission_command(&PermissionKey::from(204)).unwrap(),
            "permget permid=204"
        );
        assert_eq!(
            parse_own_permission(&row(&[
                ("permsid", "i_client_move_power"),
                ("permid", "204"),
                ("permvalue", "75"),
            ]))
            .unwrap(),
            OwnPermission {
                id: 204,
                name: "i_client_move_power".into(),
                value: 75,
            }
        );
        assert!(parse_own_permission(&row(&[("permid", "204")])).is_err());

        // Single kind -> 1 command; mixed ids and names -> 2 commands preserving indexes.
        assert!(build_get_own_permissions_batches(&[]).unwrap().is_empty());
        let same_kind = build_get_own_permissions_batches(&[
            "i_client_move_power".into(),
            "b_client_ban_list".into(),
            "i_client_move_power".into(),
        ])
        .unwrap();
        assert_eq!(
            same_kind,
            vec![(
                vec![0, 1, 2],
                "permget permsid=i_client_move_power|permsid=b_client_ban_list|permsid=i_client_move_power".into(),
            )]
        );

        let mixed = build_get_own_permissions_batches(&[
            2u32.into(),
            "a_name".into(),
            4u32.into(),
            "c_name".into(),
            2u32.into(),
        ])
        .unwrap();
        assert_eq!(
            mixed,
            vec![
                (vec![1, 3], "permget permsid=a_name|permsid=c_name".into()),
                (vec![0, 2, 4], "permget permid=2|permid=4|permid=2".into()),
            ]
        );

        assert_eq!(
            parse_permreset_token(&[row(&[("token", "adm-token-xyz")])]).unwrap(),
            "adm-token-xyz"
        );
        assert!(parse_permreset_token(&[]).is_err());
    }

    #[test]
    fn entity_and_by_type_permission_commands_match_upstream_wire_format() {
        let talk = permission_by_name("i_client_talk_power");
        let poke = permission_by_name("i_client_poke_power");
        let continue_flag = BatchOptions {
            continue_on_error: true,
        };

        // *permlist with and without -permsid
        assert_eq!(
            build_list_server_group_permissions_command(6, PermissionListOptions::default()),
            "servergrouppermlist sgid=6"
        );
        assert_eq!(
            build_list_server_group_permissions_command(6, PermissionListOptions { permsid: true }),
            "servergrouppermlist sgid=6 -permsid"
        );
        assert_eq!(
            build_list_channel_group_permissions_command(
                4,
                PermissionListOptions { permsid: true }
            ),
            "channelgrouppermlist cgid=4 -permsid"
        );
        assert_eq!(
            build_list_channel_permissions_command(2, PermissionListOptions { permsid: true }),
            "channelpermlist cid=2 -permsid"
        );
        assert_eq!(
            build_list_client_permissions_command(3, PermissionListOptions { permsid: true }),
            "clientpermlist cldbid=3 -permsid"
        );
        assert_eq!(
            build_list_channel_client_permissions_command(
                2,
                3,
                PermissionListOptions { permsid: true }
            ),
            "channelclientpermlist cid=2 cldbid=3 -permsid"
        );

        // Single adds
        assert_eq!(
            build_add_server_group_permission_command(
                6,
                &7u32.into(),
                50,
                ServerGroupPermissionOptions::default()
            )
            .unwrap(),
            "servergroupaddperm sgid=6 permid=7 permvalue=50 permnegated=0 permskip=0"
        );
        assert_eq!(
            build_add_server_group_permission_command(
                6,
                &7u32.into(),
                50,
                ServerGroupPermissionOptions {
                    negated: true,
                    skip: true,
                }
            )
            .unwrap(),
            "servergroupaddperm sgid=6 permid=7 permvalue=50 permnegated=1 permskip=1"
        );
        assert_eq!(
            build_add_server_group_permission_by_type_command(
                GroupAutoUpdateType::ServerAdmin,
                &talk,
                75,
                ServerGroupPermissionOptions::default()
            )
            .unwrap(),
            "servergroupautoaddperm sgtype=45 permsid=i_client_talk_power permvalue=75 permnegated=0 permskip=0"
        );
        assert_eq!(
            build_add_channel_permission_command(1, &86u32.into(), 50).unwrap(),
            "channeladdperm cid=1 permid=86 permvalue=50"
        );
        assert_eq!(
            build_add_client_permission_command(
                3,
                &talk,
                10,
                ClientPermissionOptions { skip: true }
            )
            .unwrap(),
            "clientaddperm cldbid=3 permsid=i_client_talk_power permvalue=10 permskip=1"
        );
        assert_eq!(
            build_add_channel_client_permission_command(2, 3, &talk, 15).unwrap(),
            "channelclientaddperm cid=2 cldbid=3 permsid=i_client_talk_power permvalue=15"
        );

        // Batch adds match upstream batches.test.ts byte for byte
        assert_eq!(
            build_add_channel_permissions_command(
                2,
                &[
                    PermissionValue::new(talk.clone(), 1),
                    PermissionValue::new(7u32, 2)
                ],
                BatchOptions::default(),
            )
            .unwrap()
            .as_deref(),
            Some(
                "channeladdperm cid=2 permsid=i_client_talk_power permvalue=1|permid=7 permvalue=2"
            )
        );
        assert_eq!(
            build_add_channel_group_permissions_command(
                4,
                &[PermissionValue::new(talk.clone(), 1)],
                BatchOptions::default(),
            )
            .unwrap()
            .as_deref(),
            Some("channelgroupaddperm cgid=4 permsid=i_client_talk_power permvalue=1")
        );
        assert_eq!(
            build_add_channel_client_permissions_command(
                2,
                3,
                &[
                    PermissionValue::new(talk.clone(), 1),
                    PermissionValue::new(poke.clone(), 2),
                ],
                BatchOptions::default(),
            )
            .unwrap()
            .as_deref(),
            Some(
                "channelclientaddperm cid=2 cldbid=3 permsid=i_client_talk_power permvalue=1|permsid=i_client_poke_power permvalue=2"
            )
        );
        assert_eq!(
            build_add_client_permissions_command(
                3,
                &[
                    ClientPermissionValue::new(talk.clone(), 1, false),
                    ClientPermissionValue::new(poke.clone(), 2, true),
                ],
                BatchOptions::default(),
            )
            .unwrap()
            .as_deref(),
            Some(
                "clientaddperm cldbid=3 permsid=i_client_talk_power permvalue=1 permskip=0|permsid=i_client_poke_power permvalue=2 permskip=1"
            )
        );
        assert_eq!(
            build_add_server_group_permissions_command(
                9,
                &[
                    ServerGroupPermissionValue::new(talk.clone(), 1, false, false),
                    ServerGroupPermissionValue::new(poke.clone(), 2, true, true),
                ],
                BatchOptions::default(),
            )
            .unwrap()
            .as_deref(),
            Some(
                "servergroupaddperm sgid=9 permsid=i_client_talk_power permvalue=1 permnegated=0 permskip=0|permsid=i_client_poke_power permvalue=2 permnegated=1 permskip=1"
            )
        );
        assert_eq!(
            build_add_server_group_permissions_by_type_command(
                GroupAutoUpdateType::QueryGuest,
                &[
                    ServerGroupPermissionValue::new(talk.clone(), 1, false, false),
                    ServerGroupPermissionValue::new(poke.clone(), 2, false, false),
                ],
            )
            .unwrap()
            .as_deref(),
            Some(
                "servergroupautoaddperm sgtype=20 permsid=i_client_talk_power permvalue=1 permnegated=0 permskip=0|permsid=i_client_poke_power permvalue=2 permnegated=0 permskip=0"
            )
        );

        // -continueonerror sits first on the 7 commands that document it
        let continue_cmds = [
            build_add_channel_permissions_command(
                2,
                &[PermissionValue::new(talk.clone(), 1)],
                continue_flag,
            )
            .unwrap()
            .unwrap(),
            build_add_channel_group_permissions_command(
                4,
                &[PermissionValue::new(talk.clone(), 1)],
                continue_flag,
            )
            .unwrap()
            .unwrap(),
            build_add_channel_client_permissions_command(
                2,
                3,
                &[PermissionValue::new(talk.clone(), 1)],
                continue_flag,
            )
            .unwrap()
            .unwrap(),
            build_add_client_permissions_command(
                3,
                &[ClientPermissionValue::new(talk.clone(), 1, false)],
                continue_flag,
            )
            .unwrap()
            .unwrap(),
            build_add_server_group_permissions_command(
                9,
                &[ServerGroupPermissionValue::new(
                    talk.clone(),
                    1,
                    false,
                    false,
                )],
                continue_flag,
            )
            .unwrap()
            .unwrap(),
            build_delete_channel_group_permissions_command(
                4,
                std::slice::from_ref(&talk),
                continue_flag,
            )
            .unwrap()
            .unwrap(),
            build_delete_server_group_permissions_command(
                9,
                std::slice::from_ref(&talk),
                continue_flag,
            )
            .unwrap()
            .unwrap(),
        ];
        assert_eq!(
            continue_cmds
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

        // Batch deletes
        let pair = [talk.clone(), poke.clone()];
        assert_eq!(
            build_delete_channel_permissions_command(2, &pair)
                .unwrap()
                .as_deref(),
            Some("channeldelperm cid=2 permsid=i_client_talk_power|permsid=i_client_poke_power")
        );
        assert_eq!(
            build_delete_channel_group_permissions_command(4, &pair, BatchOptions::default())
                .unwrap()
                .as_deref(),
            Some(
                "channelgroupdelperm cgid=4 permsid=i_client_talk_power|permsid=i_client_poke_power"
            )
        );
        assert_eq!(
            build_delete_channel_client_permissions_command(2, 3, &pair)
                .unwrap()
                .as_deref(),
            Some(
                "channelclientdelperm cid=2 cldbid=3 permsid=i_client_talk_power|permsid=i_client_poke_power"
            )
        );
        assert_eq!(
            build_delete_client_permissions_command(3, &pair)
                .unwrap()
                .as_deref(),
            Some("clientdelperm cldbid=3 permsid=i_client_talk_power|permsid=i_client_poke_power")
        );
        assert_eq!(
            build_delete_server_group_permissions_command(9, &pair, BatchOptions::default())
                .unwrap()
                .as_deref(),
            Some(
                "servergroupdelperm sgid=9 permsid=i_client_talk_power|permsid=i_client_poke_power"
            )
        );
        assert_eq!(
            build_delete_server_group_permissions_by_type_command(
                GroupAutoUpdateType::QueryGuest,
                &pair
            )
            .unwrap()
            .as_deref(),
            Some(
                "servergroupautodelperm sgtype=20 permsid=i_client_talk_power|permsid=i_client_poke_power"
            )
        );

        // Empty batch returns None; invalid permission in batch returns Err
        assert_eq!(
            build_add_channel_permissions_command(2, &[], BatchOptions::default()).unwrap(),
            None
        );
        assert_eq!(
            build_delete_client_permissions_command(3, &[]).unwrap(),
            None
        );
        assert!(
            build_add_channel_permissions_command(
                2,
                &[PermissionValue::new(0u32, 1)],
                BatchOptions::default(),
            )
            .is_err()
        );
    }
}
