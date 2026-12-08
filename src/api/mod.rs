//! High-level API — organized by domain, mirroring `teamspeak-js/src/core/api/`.

mod channels;
mod clients;
mod files;
mod server;

use crate::Client;
use crate::Error;
use crate::command::build_command_ordered;
use crate::types::PluginCommandTarget;

pub use channels::{
    get_channel_description, get_channel_info, list_channels, subscribe_all_channels,
    subscribe_channel, unsubscribe_all_channels, unsubscribe_channel,
};
pub use clients::{
    ban_client, client_kick, client_move, client_update, find_clients, get_client_ids,
    get_client_info, get_client_uid_info_by_id, list_clients, poke,
};
pub use files::{
    avatar_file_name, delete_avatar, download_avatar, download_icon, file_transfer_delete_file,
    icon_file_name, upload_avatar,
};
pub use server::{
    get_server_info, get_server_variables, list_channel_groups, list_server_groups,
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

fn validate_command_ident(ident: &str, field_name: &str) -> Result<(), Error> {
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
