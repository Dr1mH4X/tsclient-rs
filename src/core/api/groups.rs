//! Server group & channel group management and membership APIs —
//! mirrors `teamspeak-js/src/core/api/server.ts` (server groups) and `src/core/api/groups.ts` (channel groups).

use std::collections::HashMap;

use super::send_list;
use crate::Error;
use crate::client::view::{parse_channel_group, parse_server_group};
use crate::core::command::ids::{ChannelGroupID, ChannelID, ClientDBID, ServerGroupID};
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::NoDataError;
use crate::core::helpers;
use crate::core::types::{
    BatchOptions, ChannelGroup, ChannelGroupClientListOptions, ChannelGroupMembership, GroupType,
    ServerGroup, ServerGroupMember, ServerGroupRef,
};

/// Options for [`delete_server_group`] and [`delete_channel_group`], mirroring JS `GroupDeleteOptions`.
#[derive(Debug, Clone, Default)]
pub struct GroupDeleteOptions {
    /// Delete the group even while it has members; `false` by default (`force`, always sent).
    pub force: Option<bool>,
    /// Per-command execution options (abort signal, timeout, sent hook).
    pub command: CommandOptions,
}

/// Options for [`list_server_group_clients`], mirroring JS `ServerGroupClientListOptions`.
#[derive(Debug, Clone, Default)]
pub struct ServerGroupClientListOptions {
    /// Include each member's nickname and unique identifier (`-names`).
    pub names: Option<bool>,
    /// Per-command execution options (abort signal, timeout, sent hook).
    pub command: CommandOptions,
}

/// Extract the newly created or copied group ID from a group-create/copy reply,
/// matching `teamspeak-js/src/core/api/command.ts` `createdGroupID`:
/// ignores `type` and picks the highest `id` among rows whose `name` matches.
pub(crate) fn created_group_id(
    rows: &[HashMap<String, String>],
    id_key: &str,
    name: &str,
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
            .ok_or_else(|| Error::NoData(NoDataError::new(command)));
    }

    let mut id: u64 = 0;
    for row in listed {
        if row.get("name").map(String::as_str) != Some(name) {
            continue;
        }
        let row_id = helpers::parse_u64(row.get(id_key).map(String::as_str).unwrap_or(""));
        if row_id > id {
            id = row_id;
        }
    }
    if id == 0 {
        return Err(Error::NoData(NoDataError::with_message(
            command,
            format!("the server did not report the new group \"{name}\""),
        )));
    }
    Ok(id)
}

fn has_group_answer(rows: &[HashMap<String, String>], id_key: &str) -> bool {
    rows.iter()
        .any(|row| row.contains_key("name") || row.get(id_key).is_some_and(|v| !v.is_empty()))
}

// ---- Server groups ----------------------------------------------------------

/// List every server group (`servergrouplist`); an empty result (1281) returns an empty list.
pub async fn list_server_groups<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<ServerGroup>, Error> {
    let data = send_list(
        client,
        CommandRequest::named(CommandName::ServerGroupList),
        options.cloned(),
    )
    .await?;
    Ok(data.iter().map(parse_server_group).collect())
}

/// Create a server group and return its `sgid` (`servergroupadd`); handles both the full-list reply
/// and the empty-reply fallback query by name and type.
pub async fn create_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    name: &str,
    group_type: GroupType,
    options: Option<&CommandOptions>,
) -> Result<ServerGroupID, Error> {
    let req = CommandRequest::named(CommandName::ServerGroupAdd)
        .param("name", name)
        .param("type", group_type as i32);
    let rows = client.send(req, options.cloned()).await?;
    if has_group_answer(&rows, "sgid") {
        return created_group_id(&rows, "sgid", name, "servergroupadd");
    }
    let expected_type = group_type as i32;
    list_server_groups(client, options)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(NoDataError::with_message(
                "servergroupadd",
                format!("the server did not report the new group \"{name}\""),
            ))
        })
}

/// Delete a server group (`servergroupdel`).
pub async fn delete_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    options: GroupDeleteOptions,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerGroupDel)
        .param("sgid", group_id)
        .param("force", options.force.unwrap_or(false));
    client.send(req, Some(options.command)).await?;
    Ok(())
}

/// Rename a server group (`servergrouprename`).
pub async fn rename_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    name: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerGroupRename)
        .param("sgid", group_id)
        .param("name", name);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Copy server group permissions to a target group (`target_group_id != 0` overwrites it and
/// returns its id; `0` creates a new group and returns the new id).
pub async fn copy_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    source_group_id: ServerGroupID,
    target_group_id: ServerGroupID,
    name: &str,
    group_type: GroupType,
    options: Option<&CommandOptions>,
) -> Result<ServerGroupID, Error> {
    let req = CommandRequest::named(CommandName::ServerGroupCopy)
        .param("ssgid", source_group_id)
        .param("tsgid", target_group_id)
        .param("name", name)
        .param("type", group_type as i32);
    let rows = client.send(req, options.cloned()).await?;
    if target_group_id != 0 {
        return Ok(target_group_id);
    }
    if has_group_answer(&rows, "sgid") {
        return created_group_id(&rows, "sgid", name, "servergroupcopy");
    }
    let expected_type = group_type as i32;
    list_server_groups(client, options)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(NoDataError::with_message(
                "servergroupcopy",
                format!("the server did not report the new group \"{name}\""),
            ))
        })
}

/// Add one client to a server group (`servergroupaddclient`).
pub async fn add_client_to_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    client_db_id: ClientDBID,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerGroupAddClient)
        .param("sgid", group_id)
        .param("cldbid", client_db_id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Add several clients to a server group (`servergroupaddclient`); an empty list returns `Ok(())` without sending.
pub async fn add_clients_to_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    client_db_ids: &[ClientDBID],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if client_db_ids.is_empty() {
        return Ok(());
    }
    let rows: Vec<Vec<(String, ParamValue)>> = client_db_ids
        .iter()
        .map(|&cldbid| vec![("cldbid".into(), ParamValue::Uint(cldbid))])
        .collect();
    let req = CommandRequest::named(CommandName::ServerGroupAddClient)
        .flag("-continueonerror", options.continue_on_error)
        .param("sgid", group_id)
        .with_rows(rows);
    client.send(req, command_options.cloned()).await?;
    Ok(())
}

/// Remove one client from a server group (`servergroupdelclient`).
pub async fn remove_client_from_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    client_db_id: ClientDBID,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ServerGroupDelClient)
        .param("sgid", group_id)
        .param("cldbid", client_db_id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Remove several clients from a server group (`servergroupdelclient`); an empty list returns `Ok(())` without sending.
pub async fn remove_clients_from_server_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    client_db_ids: &[ClientDBID],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if client_db_ids.is_empty() {
        return Ok(());
    }
    let rows: Vec<Vec<(String, ParamValue)>> = client_db_ids
        .iter()
        .map(|&cldbid| vec![("cldbid".into(), ParamValue::Uint(cldbid))])
        .collect();
    let req = CommandRequest::named(CommandName::ServerGroupDelClient)
        .flag("-continueonerror", options.continue_on_error)
        .param("sgid", group_id)
        .with_rows(rows);
    client.send(req, command_options.cloned()).await?;
    Ok(())
}

fn parse_server_group_members(rows: &[HashMap<String, String>]) -> Vec<ServerGroupMember> {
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
pub async fn list_server_group_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    options: ServerGroupClientListOptions,
) -> Result<Vec<ServerGroupMember>, Error> {
    let req = CommandRequest::named(CommandName::ServerGroupClientList)
        .param("sgid", group_id)
        .flag("-names", options.names.unwrap_or(false));
    let data = send_list(client, req, Some(options.command)).await?;
    Ok(parse_server_group_members(&data))
}

fn parse_server_group_refs(rows: &[HashMap<String, String>]) -> Vec<ServerGroupRef> {
    rows.iter()
        .map(|row| ServerGroupRef {
            id: helpers::parse_u64(row.get("sgid").map(String::as_str).unwrap_or("")),
            name: row.get("name").cloned().unwrap_or_default(),
        })
        .collect()
}

/// List every server group a database client belongs to (`servergroupsbyclientid`); an empty result (1281) returns an empty list.
pub async fn get_server_groups_by_client<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: ClientDBID,
    options: Option<&CommandOptions>,
) -> Result<Vec<ServerGroupRef>, Error> {
    let req =
        CommandRequest::named(CommandName::ServerGroupsByClientID).param("cldbid", client_db_id);
    let data = send_list(client, req, options.cloned()).await?;
    Ok(parse_server_group_refs(&data))
}

// ---- Channel groups ---------------------------------------------------------

/// List every channel group (`channelgrouplist`); an empty result (1281) returns an empty list.
pub async fn list_channel_groups<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<ChannelGroup>, Error> {
    let data = send_list(
        client,
        CommandRequest::named(CommandName::ChannelGroupList),
        options.cloned(),
    )
    .await?;
    Ok(data.iter().map(parse_channel_group).collect())
}

/// Create a channel group and return its `cgid` (`channelgroupadd`); handles both the full-list reply
/// and the empty-reply fallback query by name and type.
pub async fn create_channel_group<C: CommandExecutor + ?Sized>(
    client: &C,
    name: &str,
    group_type: GroupType,
    options: Option<&CommandOptions>,
) -> Result<ChannelGroupID, Error> {
    let req = CommandRequest::named(CommandName::ChannelGroupAdd)
        .param("name", name)
        .param("type", group_type as i32);
    let rows = client.send(req, options.cloned()).await?;
    if has_group_answer(&rows, "cgid") {
        return created_group_id(&rows, "cgid", name, "channelgroupadd");
    }
    let expected_type = group_type as i32;
    list_channel_groups(client, options)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(NoDataError::with_message(
                "channelgroupadd",
                format!("the server did not report the new group \"{name}\""),
            ))
        })
}

/// Delete a channel group (`channelgroupdel`).
pub async fn delete_channel_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    options: GroupDeleteOptions,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ChannelGroupDel)
        .param("cgid", group_id)
        .param("force", options.force.unwrap_or(false));
    client.send(req, Some(options.command)).await?;
    Ok(())
}

/// Rename a channel group (`channelgrouprename`).
pub async fn rename_channel_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    name: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ChannelGroupRename)
        .param("cgid", group_id)
        .param("name", name);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Copy channel group permissions to a target group (`target_group_id != 0` overwrites it and
/// returns its id; `0` creates a new group and returns the new id).
pub async fn copy_channel_group<C: CommandExecutor + ?Sized>(
    client: &C,
    source_group_id: ChannelGroupID,
    target_group_id: ChannelGroupID,
    name: &str,
    group_type: GroupType,
    options: Option<&CommandOptions>,
) -> Result<ChannelGroupID, Error> {
    let req = CommandRequest::named(CommandName::ChannelGroupCopy)
        .param("scgid", source_group_id)
        .param("tcgid", target_group_id)
        .param("name", name)
        .param("type", group_type as i32);
    let rows = client.send(req, options.cloned()).await?;
    if target_group_id != 0 {
        return Ok(target_group_id);
    }
    if has_group_answer(&rows, "cgid") {
        return created_group_id(&rows, "cgid", name, "channelgroupcopy");
    }
    let expected_type = group_type as i32;
    list_channel_groups(client, options)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(NoDataError::with_message(
                "channelgroupcopy",
                format!("the server did not report the new group \"{name}\""),
            ))
        })
}

/// Set a client's channel group in a channel (`setclientchannelgroup`).
pub async fn set_client_channel_group<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    channel_id: ChannelID,
    client_db_id: ClientDBID,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::SetClientChannelGroup)
        .param("cgid", group_id)
        .param("cid", channel_id)
        .param("cldbid", client_db_id);
    client.send(req, options.cloned()).await?;
    Ok(())
}

fn parse_channel_group_memberships(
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

/// Query channel group membership (`channelgroupclientlist`, optional `cid` / `cldbid` / `cgid` filters);
/// an empty result (1281) returns an empty list.
pub async fn list_channel_group_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ChannelGroupClientListOptions,
    command_options: Option<&CommandOptions>,
) -> Result<Vec<ChannelGroupMembership>, Error> {
    let mut req = CommandRequest::named(CommandName::ChannelGroupClientList);
    if let Some(cid) = options.channel_id
        && cid != 0
    {
        req = req.param("cid", cid);
    }
    if let Some(cldbid) = options.database_id
        && cldbid != 0
    {
        req = req.param("cldbid", cldbid);
    }
    if let Some(cgid) = options.group_id
        && cgid != 0
    {
        req = req.param("cgid", cgid);
    }
    let data = send_list(client, req, command_options.cloned()).await?;
    Ok(parse_channel_group_memberships(&data))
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

    #[tokio::test]
    async fn server_and_channel_group_commands_match_js_wire_spec() {
        let exec = FakeExec::new(vec![
            Ok(vec![row(&[("sgid", "12")])]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(vec![row(&[("sgid", "15")])]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(vec![row(&[("cgid", "20")])]),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
            Ok(Vec::new()),
        ]);

        let created_sg = create_server_group(&exec, "VIP Team", GroupType::Regular, None)
            .await
            .expect("create_server_group");
        assert_eq!(created_sg, 12);

        delete_server_group(
            &exec,
            9,
            GroupDeleteOptions {
                force: Some(true),
                command: CommandOptions {
                    timeout_ms: Some(1111),
                    ..CommandOptions::default()
                },
            },
        )
        .await
        .expect("delete_server_group force=true");
        delete_server_group(
            &exec,
            9,
            GroupDeleteOptions {
                force: Some(false),
                ..GroupDeleteOptions::default()
            },
        )
        .await
        .expect("delete_server_group force=false");
        delete_server_group(&exec, 9, GroupDeleteOptions::default())
            .await
            .expect("delete_server_group default");

        rename_server_group(&exec, 9, "Mods", None)
            .await
            .expect("rename_server_group");

        let copied_sg = copy_server_group(&exec, 6, 0, "Copy", GroupType::Regular, None)
            .await
            .expect("copy_server_group");
        assert_eq!(copied_sg, 15);

        add_client_to_server_group(&exec, 9, 3, None)
            .await
            .expect("add_client_to_server_group");
        // Empty slice sends nothing.
        add_clients_to_server_group(&exec, 9, &[], BatchOptions::default(), None)
            .await
            .expect("empty add_clients");
        add_clients_to_server_group(&exec, 9, &[3, 4], BatchOptions::default(), None)
            .await
            .expect("add_clients");
        remove_client_from_server_group(&exec, 9, 3, None)
            .await
            .expect("remove_client");
        remove_clients_from_server_group(&exec, 9, &[], BatchOptions::default(), None)
            .await
            .expect("empty remove_clients");
        remove_clients_from_server_group(
            &exec,
            9,
            &[3, 4],
            BatchOptions {
                continue_on_error: true,
            },
            None,
        )
        .await
        .expect("remove_clients");

        list_server_group_clients(&exec, 9, ServerGroupClientListOptions::default())
            .await
            .expect("list_server_group_clients default");
        list_server_group_clients(
            &exec,
            9,
            ServerGroupClientListOptions {
                names: Some(false),
                ..ServerGroupClientListOptions::default()
            },
        )
        .await
        .expect("list_server_group_clients names=false");
        list_server_group_clients(
            &exec,
            9,
            ServerGroupClientListOptions {
                names: Some(true),
                command: CommandOptions {
                    timeout_ms: Some(2222),
                    ..CommandOptions::default()
                },
            },
        )
        .await
        .expect("list_server_group_clients names=true");

        let created_cg = create_channel_group(&exec, "Ops", GroupType::Template, None)
            .await
            .expect("create_channel_group");
        assert_eq!(created_cg, 20);

        delete_channel_group(
            &exec,
            5,
            GroupDeleteOptions {
                force: Some(true),
                ..GroupDeleteOptions::default()
            },
        )
        .await
        .expect("delete_channel_group force=true");
        delete_channel_group(&exec, 5, GroupDeleteOptions::default())
            .await
            .expect("delete_channel_group default");
        rename_channel_group(&exec, 5, "Admins", None)
            .await
            .expect("rename_channel_group");
        let overwritten_cg = copy_channel_group(&exec, 5, 8, "Admins", GroupType::Regular, None)
            .await
            .expect("copy_channel_group overwrite");
        assert_eq!(overwritten_cg, 8);
        set_client_channel_group(&exec, 5, 2, 11, None)
            .await
            .expect("set_client_channel_group");
        list_channel_group_clients(&exec, ChannelGroupClientListOptions::default(), None)
            .await
            .expect("list_channel_group_clients empty");
        list_channel_group_clients(
            &exec,
            ChannelGroupClientListOptions {
                channel_id: Some(2),
                database_id: Some(0), // 0 must be omitted
                group_id: Some(5),
            },
            Some(&CommandOptions {
                timeout_ms: Some(3333),
                ..CommandOptions::default()
            }),
        )
        .await
        .expect("list_channel_group_clients filtered");

        assert_eq!(
            exec.sent(),
            vec![
                "servergroupadd name=VIP\\sTeam type=1",
                "servergroupdel sgid=9 force=1",
                "servergroupdel sgid=9 force=0",
                "servergroupdel sgid=9 force=0",
                "servergrouprename sgid=9 name=Mods",
                "servergroupcopy ssgid=6 tsgid=0 name=Copy type=1",
                "servergroupaddclient sgid=9 cldbid=3",
                "servergroupaddclient sgid=9 cldbid=3|cldbid=4",
                "servergroupdelclient sgid=9 cldbid=3",
                "servergroupdelclient -continueonerror sgid=9 cldbid=3|cldbid=4",
                "servergroupclientlist sgid=9",
                "servergroupclientlist sgid=9",
                "servergroupclientlist sgid=9 -names",
                "channelgroupadd name=Ops type=0",
                "channelgroupdel cgid=5 force=1",
                "channelgroupdel cgid=5 force=0",
                "channelgrouprename cgid=5 name=Admins",
                "channelgroupcopy scgid=5 tcgid=8 name=Admins type=1",
                "setclientchannelgroup cgid=5 cid=2 cldbid=11",
                "channelgroupclientlist",
                "channelgroupclientlist cid=2 cgid=5",
            ]
        );
        let timeouts = exec.seen_timeouts();
        assert_eq!(timeouts[1], Some(1111));
        assert_eq!(timeouts[12], Some(2222));
        assert_eq!(timeouts[20], Some(3333));
    }

    #[test]
    fn created_group_id_ignores_type_and_matches_js_command_ts() {
        let full_list = vec![
            row(&[("sgid", "1"), ("name", "Guest Server Query"), ("type", "2")]),
            row(&[("sgid", "6"), ("name", "Server Admin"), ("type", "1")]),
            row(&[("sgid", "12"), ("name", "bots"), ("type", "1")]),
        ];
        assert_eq!(
            created_group_id(&full_list, "sgid", "bots", "servergroupadd").expect("full_list"),
            12
        );

        // Same name without `type`: picks highest id.
        let dup_no_type = vec![
            row(&[("sgid", "4"), ("name", "bots")]),
            row(&[("sgid", "12"), ("name", "bots")]),
        ];
        assert_eq!(
            created_group_id(&dup_no_type, "sgid", "bots", "servergroupadd").expect("dup_no_type"),
            12
        );

        // Same name across types WITH `type`: MUST ignore `type` and pick highest id (4, not 3),
        // strictly matching JS `command.ts:createdGroupID`.
        let dup_typed = vec![
            row(&[("sgid", "1"), ("name", "bots"), ("type", "0")]),
            row(&[("sgid", "3"), ("name", "bots"), ("type", "1")]),
            row(&[("sgid", "4"), ("name", "bots"), ("type", "2")]),
        ];
        assert_eq!(
            created_group_id(&dup_typed, "sgid", "bots", "servergroupadd").expect("dup_typed"),
            4
        );

        // Bare id row (ServerQuery style).
        assert_eq!(
            created_group_id(&[row(&[("cgid", "15")])], "cgid", "ops", "channelgroupadd")
                .expect("bare"),
            15
        );

        // Unrelated group row must fail rather than returning wrong id.
        assert!(matches!(
            created_group_id(
                &[row(&[("sgid", "1"), ("name", "Guest")])],
                "sgid",
                "bots",
                "servergroupadd",
            ),
            Err(Error::NoData(_))
        ));
    }

    #[tokio::test]
    async fn empty_reply_recovery_matches_name_and_type_and_forwards_options() {
        let opts = CommandOptions {
            timeout_ms: Some(4321),
            ..CommandOptions::default()
        };
        let server_rows = vec![
            row(&[("sgid", "1"), ("name", "bots"), ("type", "0")]),
            row(&[("sgid", "2"), ("name", "other"), ("type", "1")]),
            row(&[("sgid", "3"), ("name", "bots"), ("type", "1")]),
            row(&[("sgid", "4"), ("name", "bots"), ("type", "2")]),
        ];
        let exec = FakeExec::new(vec![Ok(Vec::new()), Ok(server_rows.clone())]);
        let id = create_server_group(&exec, "bots", GroupType::Regular, Some(&opts))
            .await
            .expect("recovered server group");
        assert_eq!(id, 3);
        assert_eq!(
            exec.sent(),
            vec!["servergroupadd name=bots type=1", "servergrouplist"]
        );
        assert_eq!(exec.seen_timeouts(), vec![Some(4321), Some(4321)]);

        // copy_server_group with target=0 recovers on empty reply.
        let copy_exec = FakeExec::new(vec![Ok(Vec::new()), Ok(server_rows)]);
        let copied = copy_server_group(&copy_exec, 5, 0, "bots", GroupType::Regular, None)
            .await
            .expect("recovered copied server group");
        assert_eq!(copied, 3);
        assert_eq!(
            copy_exec.sent(),
            vec![
                "servergroupcopy ssgid=5 tsgid=0 name=bots type=1",
                "servergrouplist"
            ]
        );

        // copy_server_group onto an existing group needs no lookup.
        let overwrite_exec = FakeExec::empty();
        assert_eq!(
            copy_server_group(&overwrite_exec, 5, 7, "bots", GroupType::Regular, None)
                .await
                .expect("overwrite server group"),
            7
        );
        assert_eq!(
            overwrite_exec.sent(),
            vec!["servergroupcopy ssgid=5 tsgid=7 name=bots type=1"]
        );

        // Channel group recovery + missing -> NoDataError.
        let channel_rows = vec![
            row(&[("cgid", "1"), ("name", "bots"), ("type", "0")]),
            row(&[("cgid", "3"), ("name", "bots"), ("type", "1")]),
        ];
        let cg_exec = FakeExec::new(vec![
            Ok(Vec::new()),
            Ok(channel_rows),
            Ok(Vec::new()),
            Ok(vec![row(&[("cgid", "1"), ("name", "bots"), ("type", "0")])]),
        ]);
        assert_eq!(
            create_channel_group(&cg_exec, "bots", GroupType::Regular, None)
                .await
                .expect("recovered channel group"),
            3
        );
        assert!(matches!(
            copy_channel_group(&cg_exec, 5, 0, "bots", GroupType::Regular, None).await,
            Err(Error::NoData(_))
        ));
    }

    #[tokio::test]
    async fn lists_preserve_zero_id_rows_and_handle_1281() {
        let sg_exec = FakeExec::new(vec![
            Ok(vec![
                row(&[("sgid", "0"), ("name", "Zero Group"), ("type", "1")]),
                row(&[("sgid", "6"), ("name", "Server Admin"), ("type", "1")]),
            ]),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
            Err(server_error(
                ErrorCode::PermissionsClientInsufficient.code(),
            )),
        ]);
        let groups = list_server_groups(&sg_exec, None)
            .await
            .expect("list_server_groups");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].id, 0);
        assert_eq!(groups[0].name, "Zero Group");
        assert_eq!(groups[1].id, 6);
        assert!(
            list_server_groups(&sg_exec, None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );
        assert!(list_server_groups(&sg_exec, None).await.is_err());

        let cg_exec = FakeExec::new(vec![
            Ok(vec![
                row(&[("cgid", "0"), ("name", "Zero Channel Group"), ("type", "1")]),
                row(&[("cgid", "5"), ("name", "Channel Admin"), ("type", "1")]),
            ]),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
        ]);
        let cgroups = list_channel_groups(&cg_exec, None)
            .await
            .expect("list_channel_groups");
        assert_eq!(cgroups.len(), 2);
        assert_eq!(cgroups[0].id, 0);
        assert_eq!(cgroups[1].id, 5);
        assert!(
            list_channel_groups(&cg_exec, None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );

        let member_exec = FakeExec::new(vec![
            Ok(vec![row(&[
                ("cldbid", "7"),
                ("client_nickname", "Alice"),
                ("client_unique_identifier", "uid-1="),
            ])]),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
            Ok(vec![row(&[("sgid", "6"), ("name", "Server Admin")])]),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
            Ok(vec![row(&[("cid", "2"), ("cldbid", "7"), ("cgid", "5")])]),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
        ]);
        assert_eq!(
            list_server_group_clients(&member_exec, 6, ServerGroupClientListOptions::default())
                .await
                .expect("members"),
            vec![ServerGroupMember {
                database_id: 7,
                nickname: "Alice".into(),
                uid: "uid-1=".into(),
            }]
        );
        assert!(
            list_server_group_clients(&member_exec, 6, ServerGroupClientListOptions::default())
                .await
                .expect("members 1281")
                .is_empty()
        );
        assert_eq!(
            get_server_groups_by_client(&member_exec, 7, None)
                .await
                .expect("refs"),
            vec![ServerGroupRef {
                id: 6,
                name: "Server Admin".into(),
            }]
        );
        assert!(
            get_server_groups_by_client(&member_exec, 7, None)
                .await
                .expect("refs 1281")
                .is_empty()
        );
        assert_eq!(
            list_channel_group_clients(
                &member_exec,
                ChannelGroupClientListOptions::default(),
                None
            )
            .await
            .expect("memberships"),
            vec![ChannelGroupMembership {
                channel_id: 2,
                database_id: 7,
                group_id: 5,
            }]
        );
        assert!(
            list_channel_group_clients(
                &member_exec,
                ChannelGroupClientListOptions::default(),
                None
            )
            .await
            .expect("memberships 1281")
            .is_empty()
        );
    }
}
