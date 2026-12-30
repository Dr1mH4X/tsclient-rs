//! High-level API — organized by domain, mirroring `teamspeak-js/src/core/api/`.

mod avatars;
mod channels;
mod client_db;
mod clients;
mod credentials;
mod groups;
mod icons;
mod instance;
mod moderation;
mod permissions;
mod server;

use std::collections::HashMap;

use crate::Error;
#[cfg(any(test, feature = "open-protocol"))]
use crate::core::command::build_command_ordered;
use crate::core::command::{CommandExecutor, CommandOptions, CommandRequest};
use crate::core::command_name::CommandName;
use crate::core::errors::ErrorCode;
use crate::core::types::PluginCommandTarget;

pub use avatars::avatar_file_name;
pub(crate) use avatars::md5_hex;
pub use channels::{
    create_channel, delete_channel, edit_channel, find_channels, get_channel_info, list_channels,
    move_channel,
};
pub use client_db::{
    ClientDatabaseEditOptions, ClientDatabaseEntry, ClientDatabasePageOptions, ClientDatabasePager,
    CustomProperty, CustomPropertyMatch, DEFAULT_CLIENT_DB_PAGE_SIZE, PagingOptions,
    delete_client_database, delete_custom_property, edit_client_database, find_client_database,
    find_client_database_by_uid, find_custom_property, get_client_database_info,
    iterate_client_database, list_client_database, list_custom_properties, set_custom_property,
};
pub use clients::{
    ClientKickOptions, ClientMoveOptions, close_private_chat, edit_client, find_clients,
    get_client_connection_info, get_client_dbid_by_uid, get_client_ids, get_client_name_by_dbid,
    get_client_name_by_uid, get_client_properties, get_client_uid_by_id, get_client_uid_info_by_id,
    kick_client, kick_clients, list_clients, move_client, move_clients, poke_client,
    send_chat_composing, update_client,
};
pub use credentials::{
    ApiKey, ApiKeyCreated, ApiKeyListOptions, ApiKeyOptions, ApiKeyOwner, PrivilegeKey,
    PrivilegeKeyOptions, PrivilegeKeyTarget, add_api_key, add_privilege_key, delete_api_key,
    delete_privilege_key, list_api_keys, list_privilege_keys, use_privilege_key,
};
pub use groups::{
    GroupDeleteOptions, ServerGroupClientListOptions, add_client_to_server_group,
    add_clients_to_server_group, copy_channel_group, copy_server_group, create_channel_group,
    create_server_group, delete_channel_group, delete_server_group, get_server_groups_by_client,
    list_channel_group_clients, list_channel_groups, list_server_group_clients, list_server_groups,
    remove_client_from_server_group, remove_clients_from_server_group, rename_channel_group,
    rename_server_group, set_client_channel_group,
};
pub use icons::{
    icon_file_name, icon_id_of, set_channel_group_icon, set_channel_icon, set_client_icon,
    set_server_group_icon, set_server_icon,
};
pub use instance::{
    ChannelMapping, ServerCreated, ServerDeleteOptions, ServerListOptions, ServerSnapshot,
    ServerSnapshotDeployOptions, ServerSnapshotOptions, ServerStopOptions, VirtualServer,
    create_server, create_server_snapshot, delete_server, deploy_server_snapshot, list_servers,
    send_global_message, start_server, stop_instance, stop_server,
};
pub use moderation::{
    Complaint, ComplaintListOptions, LogPage, LogViewOptions, MessageFlags, OfflineMessage,
    add_ban, add_complaint, add_log, ban_client, ban_clients, delete_all_bans,
    delete_all_complaints, delete_ban, delete_complaint, delete_message, find_bans, get_message,
    list_bans, list_complaints, list_messages, send_channel_message, send_offline_message,
    send_private_message, send_server_message, update_message_flag, view_log,
};
pub use permissions::{
    ClientPermissionOptions, ClientPermissionValue, OwnPermission, PermissionEntry, PermissionInfo,
    PermissionKey, PermissionLocation, PermissionOverviewEntry, PermissionValue,
    ServerGroupPermissionOptions, ServerGroupPermissionValue, add_channel_client_permission,
    add_channel_client_permissions, add_channel_group_permission, add_channel_group_permissions,
    add_channel_permission, add_channel_permissions, add_client_permission, add_client_permissions,
    add_server_group_permission, add_server_group_permission_by_type, add_server_group_permissions,
    add_server_group_permissions_by_type, delete_channel_client_permission,
    delete_channel_client_permissions, delete_channel_group_permission,
    delete_channel_group_permissions, delete_channel_permission, delete_channel_permissions,
    delete_client_permission, delete_client_permissions, delete_server_group_permission,
    delete_server_group_permission_by_type, delete_server_group_permissions,
    delete_server_group_permissions_by_type, find_permission, get_own_permission,
    get_own_permissions, get_permission_id_by_name, get_permission_overview,
    list_channel_client_permissions, list_channel_group_permissions, list_channel_permissions,
    list_client_permissions, list_permissions, list_server_group_permissions, permission_by_id,
    permission_by_name, reset_permissions,
};
pub use server::{
    Binding, BindingListOptions, InstanceSettings, PropertyValue, ServerSettings, ServerVersion,
    TempPassword, TempPasswordOptions, WhoAmI, add_temp_password, delete_temp_password,
    edit_instance, edit_server, get_connection_info, get_host_info, get_instance_info,
    get_server_id_by_port, get_server_info, get_version, list_bindings, list_temp_passwords,
    who_am_i,
};

/// Send a list command, normalizing `DatabaseEmptyResult` (1281) to an empty vector.
pub(crate) async fn send_list<C: CommandExecutor + ?Sized>(
    client: &C,
    request: CommandRequest,
    options: Option<CommandOptions>,
) -> Result<Vec<HashMap<String, String>>, Error> {
    match client.send(request, options).await {
        Ok(rows) => Ok(rows),
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Default timeout (ms) for commands that modify server state.
#[cfg(any(feature = "open-protocol", feature = "stream"))]
pub(crate) const CMD_TIMEOUT_MS: u64 = 10_000;

/// Build the raw escaped `plugincmd` wire line without sending it.
#[cfg(any(test, feature = "open-protocol"))]
pub(crate) fn build_plugin_command_line(
    name: &str,
    data: &str,
    target: PluginCommandTarget,
) -> String {
    let mode_str = target.target_mode().to_string();
    let target_id_str;
    let mut params = vec![
        ("name", name),
        ("data", data),
        ("targetmode", mode_str.as_str()),
    ];
    if let PluginCommandTarget::Client(id) = target {
        target_id_str = id.to_string();
        params.push(("target", target_id_str.as_str()));
    }
    build_command_ordered("plugincmd", &params)
}

/// Send a plugin command to clients in the channel (0), server (1), or a specific client (2).
pub async fn send_plugin_command<C: CommandExecutor + ?Sized>(
    client: &C,
    name: &str,
    data: &str,
    target: PluginCommandTarget,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::PluginCmd)
        .param("name", name)
        .param("data", data)
        .param("targetmode", target.target_mode());
    if let PluginCommandTarget::Client(id) = target {
        req = req.param("target", id);
    }
    client.send(req, options.cloned()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use super::*;
    use crate::core::command::encode_request;
    use crate::core::helpers::hash_password;

    struct RecordingExec {
        lines: Mutex<Vec<String>>,
        timeouts: Mutex<Vec<Option<u64>>>,
    }

    impl RecordingExec {
        fn new() -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                timeouts: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for RecordingExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, hash_password)?;
            self.lines.lock().expect("lines lock").push(line);
            self.timeouts
                .lock()
                .expect("timeouts lock")
                .push(options.and_then(|o| o.timeout_ms));
            Ok(Vec::new())
        }
    }

    #[test]
    fn build_plugin_command_line_encodes_targets_and_escaping() {
        assert_eq!(
            build_plugin_command_line("test_cmd", "hello", PluginCommandTarget::CurrentChannel),
            "plugincmd name=test_cmd data=hello targetmode=0"
        );
        assert_eq!(
            build_plugin_command_line("test_cmd", "hello", PluginCommandTarget::Server),
            "plugincmd name=test_cmd data=hello targetmode=1"
        );
        assert_eq!(
            build_plugin_command_line("test_cmd", "val 1", PluginCommandTarget::Client(15)),
            "plugincmd name=test_cmd data=val\\s1 targetmode=2 target=15"
        );
        assert_eq!(
            build_plugin_command_line("b2 plug", "a b|c/d", PluginCommandTarget::CurrentChannel),
            "plugincmd name=b2\\splug data=a\\sb\\pc\\/d targetmode=0"
        );
        assert_eq!(
            build_plugin_command_line("plug", "", PluginCommandTarget::CurrentChannel),
            "plugincmd name=plug data= targetmode=0"
        );
    }

    #[tokio::test]
    async fn send_plugin_command_encodes_all_targets_and_forwards_options() {
        let exec = RecordingExec::new();
        let opts = CommandOptions {
            timeout_ms: Some(1_234),
            ..CommandOptions::default()
        };
        send_plugin_command(
            &exec,
            "my plugin",
            "hello world",
            PluginCommandTarget::CurrentChannel,
            Some(&opts),
        )
        .await
        .expect("channel target");
        send_plugin_command(&exec, "plug", "", PluginCommandTarget::Server, None)
            .await
            .expect("server target");
        send_plugin_command(&exec, "plug", "a|b", PluginCommandTarget::Client(15), None)
            .await
            .expect("client target");

        assert_eq!(
            *exec.lines.lock().expect("lines lock"),
            vec![
                "plugincmd name=my\\splugin data=hello\\sworld targetmode=0",
                "plugincmd name=plug data= targetmode=1",
                "plugincmd name=plug data=a\\pb targetmode=2 target=15",
            ]
        );
        assert_eq!(
            *exec.timeouts.lock().expect("timeouts lock"),
            vec![Some(1_234), None, None]
        );
    }
}
