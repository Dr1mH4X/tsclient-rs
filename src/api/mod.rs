//! High-level API — organized by domain, mirroring `teamspeak-js/src/core/api/`.

mod avatars;
mod channels;
mod client_db;
mod clients;
mod credentials;
mod files;
mod groups;
mod icons;
mod moderation;
mod permissions;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "s3")]
mod s3_avatars;
mod server;

use crate::Client;
use crate::Error;
use crate::command::build_command_ordered;
use crate::types::PluginCommandTarget;

pub use avatars::{
    AvatarTransferOptions, avatar_file_name, classic_avatar_path, delete_avatar, download_avatar,
    remove_avatar, upload_avatar,
};
pub use channels::{
    create_channel, delete_channel, edit_channel, find_channels, get_channel_description,
    get_channel_info, list_channels, move_channel, subscribe_all_channels, subscribe_channel,
    unsubscribe_all_channels, unsubscribe_channel, verify_channel_password,
};
pub use client_db::{
    ClientDatabaseEditOptions, ClientDatabaseEntry, ClientDatabasePageOptions, ClientDatabasePager,
    CustomProperty, CustomPropertyMatch, DEFAULT_CLIENT_DB_PAGE_SIZE, PagingOptions,
    delete_client_database, delete_custom_property, edit_client_database, find_client_database,
    find_client_database_by_uid, find_custom_property, get_client_database_info,
    get_custom_properties, iterate_client_database, list_all_client_database, list_client_database,
    list_custom_properties, set_custom_property,
};
pub use clients::{
    client_kick, client_move, client_update, close_private_chat, edit_client, find_clients,
    get_client_connection_info, get_client_dbid_by_uid, get_client_ids, get_client_info,
    get_client_name_by_dbid, get_client_name_by_uid, get_client_uid_by_id,
    get_client_uid_info_by_id, kick_clients, list_clients, move_clients, mute_clients, poke,
    send_channel_message, send_chat_composing, send_private_message, send_server_message,
    unmute_clients, update_client, update_client_raw,
};
pub use credentials::{
    ApiKey, ApiKeyCreated, ApiKeyListOptions, ApiKeyOptions, ApiKeyOwner, PrivilegeKey,
    PrivilegeKeyOptions, PrivilegeKeyTarget, add_api_key, add_privilege_key, delete_api_key,
    delete_privilege_key, list_api_keys, list_privilege_keys, set_query_login, use_privilege_key,
};
pub use files::{
    DEFAULT_FILE_TREE_MAX_DEPTH, DownloadFileOptions, FileTransfer, FileTransferDefaults,
    UploadFileOptions, create_directory, delete_file, download_file, download_file_to_writer,
    file_transfer_delete_file, get_file_info, get_file_infos, init_file_download, init_file_upload,
    list_active_transfers, list_files, list_files_recursive, rename_file, stop_file_transfer,
    upload_file, upload_file_stream,
};
pub use groups::{
    add_client_to_server_group, add_clients_to_server_group, copy_channel_group, copy_server_group,
    create_channel_group, create_server_group, delete_channel_group, delete_server_group,
    get_server_groups_by_client, list_channel_group_clients, list_channel_groups,
    list_server_group_clients, list_server_groups, remove_client_from_server_group,
    remove_clients_from_server_group, rename_channel_group, rename_server_group,
    set_client_channel_group,
};
pub use icons::{
    classic_icon_path, download_icon, icon_file_name, icon_id_of, remove_icon,
    set_channel_group_icon, set_channel_icon, set_client_icon, set_server_group_icon,
    set_server_icon, upload_icon,
};
pub use moderation::{
    Complaint, ComplaintListOptions, LogPage, LogViewOptions, MessageFlags, OfflineMessage,
    add_ban, add_complaint, add_log, ban_client, ban_clients, delete_all_bans,
    delete_all_complaints, delete_ban, delete_complaint, delete_message, find_bans, get_message,
    list_bans, list_complaints, list_messages, send_offline_message, update_message_flag, view_log,
};
pub use permissions::{
    ClientPermissionOptions, ClientPermissionValue, OwnPermission, PermissionEntry,
    PermissionIdMapping, PermissionInfo, PermissionKey, PermissionListOptions, PermissionLocation,
    PermissionOverviewEntry, PermissionValue, ServerGroupPermissionOptions,
    ServerGroupPermissionValue, add_channel_client_permission, add_channel_client_permissions,
    add_channel_group_permission, add_channel_group_permissions, add_channel_permission,
    add_channel_permissions, add_client_permission, add_client_permissions,
    add_server_group_permission, add_server_group_permission_by_type, add_server_group_permissions,
    add_server_group_permissions_by_type, delete_channel_client_permission,
    delete_channel_client_permissions, delete_channel_group_permission,
    delete_channel_group_permissions, delete_channel_permission, delete_channel_permissions,
    delete_client_permission, delete_client_permissions, delete_server_group_permission,
    delete_server_group_permission_by_type, delete_server_group_permissions,
    delete_server_group_permissions_by_type, find_permission, get_own_permission,
    get_own_permissions, get_permission_id_by_name, get_permission_ids_by_name,
    get_permission_overview, list_channel_client_permissions, list_channel_group_permissions,
    list_channel_permissions, list_client_permissions, list_permissions,
    list_server_group_permissions, permission_by_id, permission_by_name, reset_permissions,
};
#[cfg(feature = "s3")]
pub use s3::{
    DownloadS3FileOptions, S3Defaults, S3DownloadDataOptions, S3Files, S3TransferOptions,
    UploadS3FileOptions, complete_s3_file_upload, delete_s3_file, download_s3_file,
    download_s3_file_data, download_s3_file_to_writer, init_s3_file_download, init_s3_file_upload,
    list_s3_files, rename_s3_file, rename_s3_files, upload_s3_file, upload_s3_file_data,
};
#[cfg(feature = "s3")]
pub use s3_avatars::{
    S3AvatarOptions, download_s3_avatar, download_s3_icon, remove_s3_avatar, remove_s3_icon,
    s3_avatar_path, s3_icon_path, upload_s3_avatar, upload_s3_icon,
};
pub use server::{
    ServerVersion, TempPassword, TempPasswordOptions, WhoAmI, add_temp_password,
    delete_temp_password, edit_server, get_server_connection_info, get_server_info,
    get_server_variables, get_version, list_temp_passwords, verify_server_password, who_am_i,
};

/// Default timeout (ms) for commands that modify server state.
pub(crate) const CMD_TIMEOUT_MS: u64 = 10_000;

/// Shorter timeout (ms) for read-only queries.
pub(crate) const QUERY_TIMEOUT_MS: u64 = 5_000;

/// Build the raw escaped `plugincmd` wire line without sending it.
pub(crate) fn build_plugin_command_line(
    name: &str,
    data: &str,
    target: PluginCommandTarget,
    target_id: Option<i32>,
) -> Result<String, Error> {
    let mode_str = (target as i32).to_string();
    let target_id_str;
    let mut params = vec![
        ("name", name),
        ("data", data),
        ("targetmode", mode_str.as_str()),
    ];
    match target {
        PluginCommandTarget::Client => {
            let id = target_id.ok_or_else(|| {
                Error::Teamspeak(
                    "target_id is required for PluginCommandTarget::Client".to_string(),
                )
            })?;
            target_id_str = id.to_string();
            params.push(("target", target_id_str.as_str()));
        }
        PluginCommandTarget::CurrentChannel | PluginCommandTarget::Server => {
            if target_id.is_some() {
                return Err(Error::Teamspeak(
                    "target_id is only allowed for PluginCommandTarget::Client".to_string(),
                ));
            }
        }
    }
    Ok(build_command_ordered("plugincmd", &params))
}

/// Send a plugin command to clients in the channel (0), server (1), or a specific client (2).
pub async fn send_plugin_command(
    client: &Client,
    name: &str,
    data: &str,
    target: PluginCommandTarget,
    target_id: Option<i32>,
) -> Result<(), Error> {
    let cmd = build_plugin_command_line(name, data, target, target_id)?;
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn validate_command_ident(ident: &str, field_name: &str) -> Result<(), Error> {
    if ident.is_empty() {
        return Err(Error::Teamspeak(format!("{field_name} cannot be empty")));
    }
    if ident
        .chars()
        .any(|c| c.is_whitespace() || c == '=' || c == '|' || c == '\\' || c == '\0')
    {
        return Err(Error::Teamspeak(format!(
            "invalid character in {field_name}: {ident}"
        )));
    }
    Ok(())
}

/// Build and execute an arbitrary protocol command with escaped key-value parameters.
pub async fn send_raw_command(
    client: &Client,
    cmd: &str,
    params: &[(&str, &str)],
) -> Result<(), Error> {
    validate_command_ident(cmd, "command name")?;
    for &(k, v) in params {
        validate_command_ident(k, "parameter key")?;
        if v.contains('\0') {
            return Err(Error::Teamspeak(format!(
                "parameter value for '{k}' cannot contain NUL byte"
            )));
        }
    }
    let built = build_command_ordered(cmd, params);
    client.exec_command(&built, CMD_TIMEOUT_MS).await
}

/// Send a text message to a client (target_mode=1), channel (2), or server (3).
pub async fn send_text_message(
    client: &Client,
    target_mode: i32,
    target_id: u64,
    message: &str,
) -> Result<(), Error> {
    let cmd = build_command_ordered(
        "sendtextmessage",
        &[
            ("targetmode", &target_mode.to_string()),
            ("target", &target_id.to_string()),
            ("msg", message),
        ],
    );
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}
