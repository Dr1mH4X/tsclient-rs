//! Client query, move, poke, mute, update, edit, kick, chat-state, and lookup APIs.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::client::transport::PacketLoss;
use crate::client::view::parse_client;
use crate::core::command::{build_command_ordered, build_command_owned, build_command_rows};
use crate::core::helpers;
use crate::core::types::{
    ClientConnectionInfo, ClientDatabaseName, ClientEditProperties, ClientFindOptions, ClientInfo,
    ClientListOptions, ClientMatch, ClientTraffic, ClientTrafficByClass, ClientUidInfo,
    ClientUpdateProperties, ClientsKickOptions, ClientsMoveOptions, KickReason, TextMessageTarget,
};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

pub(crate) fn build_client_move_command(clid: i32, channel_id: u64, password: &str) -> String {
    let clid_str = clid.to_string();
    let cid_str = channel_id.to_string();
    let hashed = helpers::hash_password(password);
    let mut params = vec![("clid", clid_str.as_str()), ("cid", cid_str.as_str())];
    if !hashed.is_empty() {
        params.push(("cpw", hashed.as_str()));
    }
    build_command_ordered("clientmove", &params)
}

/// Move a client to a different channel.
pub async fn client_move(
    client: &Client,
    clid: i32,
    channel_id: u64,
    password: &str,
) -> Result<(), Error> {
    let cmd = build_client_move_command(clid, channel_id, password);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_move_clients_command(
    client_ids: &[i32],
    channel_id: u64,
    options: &ClientsMoveOptions,
) -> Option<String> {
    if client_ids.is_empty() {
        return None;
    }
    let mut common: Vec<(String, String)> = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("cid".into(), channel_id.to_string()));
    if let Some(pw) = options.password.as_deref()
        && !pw.is_empty()
    {
        common.push(("cpw".into(), helpers::hash_password(pw)));
    }
    let rows: Vec<Vec<(String, String)>> = client_ids
        .iter()
        .map(|clid| vec![("clid".into(), clid.to_string())])
        .collect();
    build_command_rows("clientmove", &common, &rows)
}

/// Move several clients to a channel (`clientmove`); an empty list returns `Ok(())` without sending, and plaintext passwords are hashed automatically.
pub async fn move_clients(
    client: &Client,
    client_ids: &[i32],
    channel_id: u64,
    options: &ClientsMoveOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_move_clients_command(client_ids, channel_id, options) else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Send a poke message to a client.
pub async fn poke(client: &Client, clid: i32, message: &str) -> Result<(), Error> {
    let cmd = build_command_ordered(
        "clientpoke",
        &[("clid", &clid.to_string()), ("msg", message)],
    );
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Fetch raw clientinfo for a given clid.
pub async fn get_client_info(client: &Client, clid: i32) -> Result<HashMap<String, String>, Error> {
    let data = client
        .exec_command_with_response(&format!("clientinfo clid={clid}"), QUERY_TIMEOUT_MS)
        .await?;
    data.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("clientinfo")))
}

pub(crate) fn build_list_clients_command(options: ClientListOptions) -> String {
    let mut parts: Vec<&str> = vec!["clientlist"];
    if options.uid {
        parts.push("-uid");
    }
    if options.away {
        parts.push("-away");
    }
    if options.voice {
        parts.push("-voice");
    }
    if options.groups {
        parts.push("-groups");
    }
    if options.times {
        parts.push("-times");
    }
    if options.info {
        parts.push("-info");
    }
    if options.country {
        parts.push("-country");
    }
    if options.ip {
        parts.push("-ip");
    }
    if options.badges {
        parts.push("-badges");
    }
    if options.icon {
        parts.push("-icon");
    }
    parts.join(" ")
}

/// List online clients, with extra server fields controlled by [`ClientListOptions`], parsed by the shared `view::parse_client`.
pub async fn list_clients(
    client: &Client,
    options: ClientListOptions,
) -> Result<Vec<ClientInfo>, Error> {
    let cmd = build_list_clients_command(options);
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
    Ok(data.iter().filter_map(parse_client).collect())
}

pub(crate) fn build_find_clients_command(pattern: &str, options: ClientFindOptions) -> String {
    let mut cmd = build_command_ordered("clientfind", &[("pattern", pattern)]);
    if options.channel_id {
        cmd.push_str(" -cid");
    }
    if options.channel_uid {
        cmd.push_str(" -chuid");
    }
    cmd
}

/// Fuzzy-search online clients by nickname substring (`clientfind`); no match (512 / 1281) returns an empty list.
pub async fn find_clients(
    client: &Client,
    pattern: &str,
    options: ClientFindOptions,
) -> Result<Vec<ClientMatch>, Error> {
    let cmd = build_find_clients_command(pattern, options);
    let data = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err)
            if err.is_server_error_code(ErrorCode::ClientInvalidID)
                || err.is_server_error_code(ErrorCode::DatabaseEmptyResult) =>
        {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data
        .into_iter()
        .map(|row| ClientMatch {
            id: helpers::parse_u16(row.get("clid").map(String::as_str).unwrap_or("")),
            nickname: row.get("client_nickname").cloned().unwrap_or_default(),
            channel_id: row.get("cid").map(|v| helpers::parse_u64(v)),
            channel_uid: row.get("chuid").cloned(),
        })
        .collect())
}

/// Look up UID, nickname, and myTeamSpeak ID of an online client by `clid` (`clientgetuidfromclid`).
pub async fn get_client_uid_info_by_id(client: &Client, clid: i32) -> Result<ClientUidInfo, Error> {
    let clid_str = clid.to_string();
    let cmd = build_command_ordered("clientgetuidfromclid", &[("clid", clid_str.as_str())]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .find(|row| row.get("cluid").is_some_and(|uid| !uid.is_empty()))
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::new(
                "clientgetuidfromclid",
            ))
        })?;
    Ok(ClientUidInfo {
        client_id: helpers::parse_u16(row.get("clid").map(String::as_str).unwrap_or("")),
        uid: row.get("cluid").cloned().unwrap_or_default(),
        nickname: row.get("nickname").cloned().unwrap_or_default(),
        mytsid: row.get("mytsid").cloned().unwrap_or_default(),
    })
}

/// Look up the UID of an online client by `clid` (`clientgetuidfromclid`).
pub async fn get_client_uid_by_id(client: &Client, clid: i32) -> Result<String, Error> {
    get_client_uid_info_by_id(client, clid)
        .await
        .map(|info| info.uid)
}

pub(crate) fn parse_client_dbid_row(
    rows: &[HashMap<String, String>],
    _uid: &str,
) -> Result<u64, Error> {
    rows.iter()
        .find_map(|row| row.get("cldbid").filter(|v| !v.is_empty()))
        .map(|raw| helpers::parse_u64(raw))
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::new(
                "clientgetdbidfromuid",
            ))
        })
}

/// Look up a persistent database id by `uid` (`clientgetdbidfromuid`).
pub async fn get_client_dbid_by_uid(client: &Client, uid: &str) -> Result<u64, Error> {
    let cmd = build_command_ordered("clientgetdbidfromuid", &[("cluid", uid)]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    parse_client_dbid_row(&data, uid)
}

pub(crate) fn parse_client_database_name(
    rows: &[HashMap<String, String>],
    command: &str,
) -> Result<ClientDatabaseName, Error> {
    let row = rows
        .iter()
        .find(|row| row.get("cldbid").is_some_and(|v| !v.is_empty()))
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new(command)))?;
    Ok(ClientDatabaseName {
        database_id: helpers::parse_u64(row.get("cldbid").map(String::as_str).unwrap_or("")),
        name: row.get("name").cloned().unwrap_or_default(),
        uid: row.get("cluid").cloned().unwrap_or_default(),
    })
}

/// Look up nickname and UID in a database record by `cldbid` (`clientgetnamefromdbid`).
pub async fn get_client_name_by_dbid(
    client: &Client,
    client_db_id: u64,
) -> Result<ClientDatabaseName, Error> {
    let dbid_str = client_db_id.to_string();
    let cmd = build_command_ordered("clientgetnamefromdbid", &[("cldbid", dbid_str.as_str())]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    parse_client_database_name(&data, "clientgetnamefromdbid")
}

/// Look up database id and nickname by `uid` (`clientgetnamefromuid`).
pub async fn get_client_name_by_uid(
    client: &Client,
    uid: &str,
) -> Result<ClientDatabaseName, Error> {
    let cmd = build_command_ordered("clientgetnamefromuid", &[("cluid", uid)]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    parse_client_database_name(&data, "clientgetnamefromuid")
}

/// Look up every online session (`clid` and nickname) for a UID across channels (`clientgetids`).
pub async fn get_client_ids(client: &Client, uid: &str) -> Result<Vec<ClientMatch>, Error> {
    let cmd = build_command_ordered("clientgetids", &[("cluid", uid)]);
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
    Ok(data
        .into_iter()
        .map(|row| ClientMatch {
            id: helpers::parse_u16(row.get("clid").map(String::as_str).unwrap_or("")),
            nickname: row.get("name").cloned().unwrap_or_default(),
            channel_id: None,
            channel_uid: None,
        })
        .collect())
}

pub(crate) fn build_client_kick_command(clid: i32, reason: KickReason, reasonmsg: &str) -> String {
    let clid_str = clid.to_string();
    let reasonid_str = (reason as i32).to_string();
    let mut params = vec![
        ("clid", clid_str.as_str()),
        ("reasonid", reasonid_str.as_str()),
    ];
    if !reasonmsg.is_empty() {
        params.push(("reasonmsg", reasonmsg));
    }
    build_command_ordered("clientkick", &params)
}

/// Kick a client from the channel or server.
///
/// `reason` controls whether the kick removes from channel (`KickReason::Channel`)
/// or from the entire server (`KickReason::Server`).
pub async fn client_kick(
    client: &Client,
    clid: i32,
    reason: KickReason,
    reasonmsg: &str,
) -> Result<(), Error> {
    let cmd = build_client_kick_command(clid, reason, reasonmsg);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_kick_clients_command(
    client_ids: &[i32],
    reason: KickReason,
    options: &ClientsKickOptions,
) -> Option<String> {
    if client_ids.is_empty() {
        return None;
    }
    let mut common: Vec<(String, String)> = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("reasonid".into(), (reason as i32).to_string()));
    if let Some(msg) = options.reason_message.as_deref()
        && !msg.is_empty()
    {
        common.push(("reasonmsg".into(), msg.to_string()));
    }
    let rows: Vec<Vec<(String, String)>> = client_ids
        .iter()
        .map(|clid| vec![("clid".into(), clid.to_string())])
        .collect();
    build_command_rows("clientkick", &common, &rows)
}

/// Kick several clients (`clientkick`); an empty list returns `Ok(())` without sending.
pub async fn kick_clients(
    client: &Client,
    client_ids: &[i32],
    reason: KickReason,
    options: &ClientsKickOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_kick_clients_command(client_ids, reason, options) else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_mute_clients_command(cmd: &str, client_ids: &[i32]) -> Option<String> {
    if client_ids.is_empty() {
        return None;
    }
    let rows: Vec<Vec<(String, String)>> = client_ids
        .iter()
        .map(|clid| vec![("clid".into(), clid.to_string())])
        .collect();
    build_command_rows(cmd, &[], &rows)
}

/// Locally mute voice from one or more clients (`clientmute`); an empty list returns `Ok(())` without sending.
pub async fn mute_clients(client: &Client, client_ids: &[i32]) -> Result<(), Error> {
    let Some(cmd) = build_mute_clients_command("clientmute", client_ids) else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Locally unmute one or more clients (`clientunmute`); an empty list returns `Ok(())` without sending.
pub async fn unmute_clients(client: &Client, client_ids: &[i32]) -> Result<(), Error> {
    let Some(cmd) = build_mute_clients_command("clientunmute", client_ids) else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_update_client_command(props: &ClientUpdateProperties) -> String {
    let mut params: Vec<(String, String)> = Vec::new();
    let push_bool = |out: &mut Vec<(String, String)>, key: &str, v: Option<bool>| {
        if let Some(b) = v {
            out.push((key.to_string(), if b { "1" } else { "0" }.to_string()));
        }
    };

    if let Some(ref v) = props.nickname {
        params.push(("client_nickname".into(), v.clone()));
    }
    if let Some(ref v) = props.nickname_phonetic {
        params.push(("client_nickname_phonetic".into(), v.clone()));
    }
    push_bool(&mut params, "client_away", props.away);
    if let Some(ref v) = props.away_message {
        params.push(("client_away_message".into(), v.clone()));
    }
    push_bool(&mut params, "client_input_muted", props.input_muted);
    push_bool(&mut params, "client_output_muted", props.output_muted);
    push_bool(
        &mut params,
        "client_outputonly_muted",
        props.output_only_muted,
    );
    push_bool(&mut params, "client_input_hardware", props.input_hardware);
    push_bool(&mut params, "client_output_hardware", props.output_hardware);
    push_bool(
        &mut params,
        "client_is_channel_commander",
        props.is_channel_commander,
    );
    push_bool(&mut params, "client_is_recording", props.is_recording);
    push_bool(&mut params, "client_talk_request", props.is_requesting_talk);
    if let Some(ref v) = props.talk_request_message {
        params.push(("client_talk_request_msg".into(), v.clone()));
    }
    if let Some(ref v) = props.description {
        params.push(("client_description".into(), v.clone()));
    }
    push_bool(&mut params, "client_is_talker", props.is_talker);
    if let Some(ref v) = props.avatar {
        params.push(("client_flag_avatar".into(), v.clone()));
    }
    if let Some(ref v) = props.badges {
        params.push(("client_badges".into(), v.clone()));
    }
    if let Some(ref v) = props.meta_data {
        params.push(("client_meta_data".into(), v.clone()));
    }
    if let Some(ref v) = props.country {
        params.push(("client_country".into(), v.clone()));
    }
    build_command_owned("clientupdate", &params)
}

/// Typed update of local state (`clientupdate`); only `Some(...)` fields are sent, and `Some("")` clears.
pub async fn update_client(
    client: &Client,
    properties: &ClientUpdateProperties,
) -> Result<(), Error> {
    let cmd = build_update_client_command(properties);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Update client properties via raw key-value pairs (`clientupdate`).
///
/// Example: `client_update(client, &[("client_description", "hello world")]).await`
pub async fn client_update(client: &Client, params: &[(&str, &str)]) -> Result<(), Error> {
    let cmd = build_command_ordered("clientupdate", params);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Raw key/value slice variant of `clientupdate`, equivalent to [`client_update`].
pub async fn update_client_raw(client: &Client, params: &[(&str, &str)]) -> Result<(), Error> {
    client_update(client, params).await
}

pub(crate) fn build_edit_client_command(clid: i32, props: &ClientEditProperties) -> String {
    let mut params: Vec<(String, String)> = vec![("clid".into(), clid.to_string())];
    if let Some(ref v) = props.description {
        params.push(("client_description".into(), v.clone()));
    }
    if let Some(v) = props.is_talker {
        params.push((
            "client_is_talker".into(),
            if v { "1" } else { "0" }.to_string(),
        ));
    }
    build_command_owned("clientedit", &params)
}

/// Edit editable properties of another client (`clientedit`).
pub async fn edit_client(
    client: &Client,
    clid: i32,
    properties: &ClientEditProperties,
) -> Result<(), Error> {
    let cmd = build_edit_client_command(clid, properties);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

fn read_client_traffic(row: &HashMap<String, String>, direction: &str) -> ClientTrafficByClass {
    let class = |c: &str| {
        let u64_val = |key: String| {
            row.get(&key)
                .map(|s| helpers::parse_u64_num(s))
                .unwrap_or(0)
        };
        ClientTraffic {
            packets: u64_val(format!("connection_packets_{direction}_{c}")),
            bytes: u64_val(format!("connection_bytes_{direction}_{c}")),
            bandwidth_last_second: u64_val(format!(
                "connection_bandwidth_{direction}_last_second_{c}"
            )),
            bandwidth_last_minute: u64_val(format!(
                "connection_bandwidth_{direction}_last_minute_{c}"
            )),
        }
    };
    ClientTrafficByClass {
        speech: class("speech"),
        keepalive: class("keepalive"),
        control: class("control"),
    }
}

fn read_packet_loss(row: &HashMap<String, String>, way: &str) -> PacketLoss {
    let f64_val = |key: String| row.get(&key).map(|s| helpers::parse_f64(s)).unwrap_or(0.0);
    PacketLoss {
        speech: f64_val(format!("connection_{way}_packetloss_speech")),
        keepalive: f64_val(format!("connection_{way}_packetloss_keepalive")),
        control: f64_val(format!("connection_{way}_packetloss_control")),
        total: f64_val(format!("connection_{way}_packetloss_total")),
    }
}

pub(crate) fn parse_client_connection_info(row: &HashMap<String, String>) -> ClientConnectionInfo {
    let u64_field = |key: &str| row.get(key).map(|s| helpers::parse_u64_num(s)).unwrap_or(0);
    let f64_field = |key: &str| row.get(key).map(|s| helpers::parse_f64(s)).unwrap_or(0.0);
    ClientConnectionInfo {
        id: helpers::parse_u16(row.get("clid").map(String::as_str).unwrap_or("")),
        ping_ms: f64_field("connection_ping"),
        ping_deviation_ms: f64_field("connection_ping_deviation"),
        connected_time_ms: u64_field("connection_connected_time"),
        idle_time_ms: u64_field("connection_idle_time"),
        ip: row.get("connection_client_ip").cloned(),
        port: row
            .get("connection_client_port")
            .map(|s| helpers::parse_u16(s) as u16),
        sent: read_client_traffic(row, "sent"),
        received: read_client_traffic(row, "received"),
        server_to_client_loss: read_packet_loss(row, "server2client"),
        client_to_server_loss: read_packet_loss(row, "client2server"),
        file_transfer_bandwidth_sent: u64_field("connection_filetransfer_bandwidth_sent"),
        file_transfer_bandwidth_received: u64_field("connection_filetransfer_bandwidth_received"),
    }
}

/// Query connection statistics for a client (`getconnectioninfo clid=...` -> `notifyconnectioninfo`).
pub async fn get_client_connection_info(
    client: &Client,
    clid: i32,
) -> Result<ClientConnectionInfo, Error> {
    let clid_str = clid.to_string();
    let cmd = build_command_ordered("getconnectioninfo", &[("clid", clid_str.as_str())]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .first()
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("getconnectioninfo")))?;
    Ok(parse_client_connection_info(row))
}

pub(crate) fn build_chat_composing_command(clid: i32) -> String {
    build_command_ordered("clientchatcomposing", &[("clid", &clid.to_string())])
}

/// Tell a peer this client is typing a private message (`clientchatcomposing`).
pub async fn send_chat_composing(client: &Client, clid: i32) -> Result<(), Error> {
    let cmd = build_chat_composing_command(clid);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_close_private_chat_command(clid: i32) -> String {
    build_command_ordered("clientchatclosed", &[("clid", &clid.to_string())])
}

/// Tell a peer this client closed the private chat window (`clientchatclosed`).
pub async fn close_private_chat(client: &Client, clid: i32) -> Result<(), Error> {
    let cmd = build_close_private_chat_command(clid);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_private_message_command(clid: i32, message: &str) -> String {
    let mode = (TextMessageTarget::Client as i32).to_string();
    let target = clid.to_string();
    build_command_ordered(
        "sendtextmessage",
        &[
            ("targetmode", mode.as_str()),
            ("target", target.as_str()),
            ("msg", message),
        ],
    )
}

/// Send a private text message (`sendtextmessage targetmode=1 target=<clid> msg=...`).
pub async fn send_private_message(client: &Client, clid: i32, message: &str) -> Result<(), Error> {
    let cmd = build_private_message_command(clid, message);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_channel_message_command(message: &str) -> String {
    let mode = (TextMessageTarget::Channel as i32).to_string();
    build_command_ordered(
        "sendtextmessage",
        &[("targetmode", mode.as_str()), ("msg", message)],
    )
}

/// Send a channel text message (`sendtextmessage targetmode=2 msg=...`, no `target`).
pub async fn send_channel_message(client: &Client, message: &str) -> Result<(), Error> {
    let cmd = build_channel_message_command(message);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_server_message_command(message: &str) -> String {
    let mode = (TextMessageTarget::Server as i32).to_string();
    build_command_ordered(
        "sendtextmessage",
        &[("targetmode", mode.as_str()), ("msg", message)],
    )
}

/// Send a server-wide text message (`sendtextmessage targetmode=3 msg=...`, no `target`).
pub async fn send_server_message(client: &Client, message: &str) -> Result<(), Error> {
    let cmd = build_server_message_command(message);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_list_and_find_command_builders_format_flags() {
        assert_eq!(
            build_list_clients_command(ClientListOptions::default()),
            "clientlist -uid"
        );
        assert_eq!(
            build_list_clients_command(ClientListOptions {
                uid: true,
                away: true,
                voice: true,
                groups: true,
                times: true,
                info: true,
                country: true,
                ip: true,
                badges: true,
                icon: true,
            }),
            "clientlist -uid -away -voice -groups -times -info -country -ip -badges -icon"
        );
        assert_eq!(
            build_list_clients_command(ClientListOptions {
                uid: false,
                ..ClientListOptions::default()
            }),
            "clientlist"
        );
        assert_eq!(
            build_find_clients_command("Bob Ross", ClientFindOptions::default()),
            "clientfind pattern=Bob\\sRoss"
        );
        assert_eq!(
            build_find_clients_command(
                "Bob",
                ClientFindOptions {
                    channel_id: true,
                    channel_uid: true,
                }
            ),
            "clientfind pattern=Bob -cid -chuid"
        );
    }

    #[test]
    fn client_move_omits_empty_cpw_and_hashes_non_empty_password() {
        assert_eq!(
            build_client_move_command(7, 42, ""),
            "clientmove clid=7 cid=42"
        );

        let cmd = build_client_move_command(7, 42, "secret");
        assert_eq!(
            cmd,
            "clientmove clid=7 cid=42 cpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        );
        let parsed = crate::core::command::parse_command(&cmd).expect("valid command");
        assert_eq!(
            parsed.params.get("cpw").map(String::as_str),
            Some("5en6G6MezRroT3XKqkdPOmY/BfQ=")
        );
    }

    #[test]
    fn batch_move_kick_and_mute_commands_match_wire_spec() {
        assert_eq!(
            build_move_clients_command(&[], 3, &ClientsMoveOptions::default()),
            None
        );
        assert_eq!(
            build_move_clients_command(&[5, 6, 7], 3, &ClientsMoveOptions::default()).as_deref(),
            Some("clientmove cid=3 clid=5|clid=6|clid=7")
        );
        assert_eq!(
            build_move_clients_command(
                &[5, 6],
                3,
                &ClientsMoveOptions {
                    password: Some("secret".into()),
                    continue_on_error: true,
                }
            )
            .as_deref(),
            Some(
                "clientmove -continueonerror cid=3 cpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ= clid=5|clid=6"
            )
        );

        assert_eq!(
            build_kick_clients_command(&[], KickReason::Channel, &ClientsKickOptions::default()),
            None
        );
        assert_eq!(
            build_kick_clients_command(
                &[5, 6, 7],
                KickReason::Channel,
                &ClientsKickOptions {
                    reason_message: Some("bye now".into()),
                    continue_on_error: false,
                }
            )
            .as_deref(),
            Some("clientkick reasonid=4 reasonmsg=bye\\snow clid=5|clid=6|clid=7")
        );
        assert_eq!(
            build_kick_clients_command(
                &[5, 6, 7],
                KickReason::Server,
                &ClientsKickOptions {
                    reason_message: Some(String::new()),
                    continue_on_error: true,
                }
            )
            .as_deref(),
            Some("clientkick -continueonerror reasonid=5 clid=5|clid=6|clid=7")
        );
        assert_eq!(
            build_client_kick_command(4, KickReason::Server, "bye"),
            "clientkick clid=4 reasonid=5 reasonmsg=bye"
        );
        assert_eq!(
            build_client_kick_command(4, KickReason::Channel, ""),
            "clientkick clid=4 reasonid=4"
        );

        assert_eq!(build_mute_clients_command("clientmute", &[]), None);
        assert_eq!(
            build_mute_clients_command("clientmute", &[3, 7]).as_deref(),
            Some("clientmute clid=3|clid=7")
        );
        assert_eq!(
            build_mute_clients_command("clientunmute", &[3, 7]).as_deref(),
            Some("clientunmute clid=3|clid=7")
        );
        assert_eq!(
            build_mute_clients_command("clientmute", &[5]).as_deref(),
            Some("clientmute clid=5")
        );
    }

    #[test]
    fn update_edit_chat_state_and_message_shortcuts_encode_wire_format() {
        let update = ClientUpdateProperties {
            nickname: Some("Alice Bot".into()),
            away: Some(true),
            away_message: Some(String::new()),
            input_muted: Some(false),
            output_only_muted: Some(true),
            is_channel_commander: Some(true),
            description: Some("helper".into()),
            is_talker: Some(true),
            nickname_phonetic: Some("al-iss".into()),
            meta_data: Some("k=v".into()),
            country: Some("DE".into()),
            badges: Some("overwolf=0".into()),
            ..ClientUpdateProperties::default()
        };
        assert_eq!(
            build_update_client_command(&update),
            "clientupdate client_nickname=Alice\\sBot client_nickname_phonetic=al-iss client_away=1 client_away_message= client_input_muted=0 client_outputonly_muted=1 client_is_channel_commander=1 client_description=helper client_is_talker=1 client_badges=overwolf=0 client_meta_data=k=v client_country=DE"
        );

        assert_eq!(
            build_edit_client_command(
                9,
                &ClientEditProperties {
                    description: Some("VIP".into()),
                    is_talker: Some(false),
                }
            ),
            "clientedit clid=9 client_description=VIP client_is_talker=0"
        );

        assert_eq!(
            build_chat_composing_command(7),
            "clientchatcomposing clid=7"
        );
        assert_eq!(
            build_close_private_chat_command(7),
            "clientchatclosed clid=7"
        );
        assert_eq!(
            build_private_message_command(7, "hi there"),
            "sendtextmessage targetmode=1 target=7 msg=hi\\sthere"
        );
        assert_eq!(
            build_channel_message_command("hello room"),
            "sendtextmessage targetmode=2 msg=hello\\sroom"
        );
        assert_eq!(
            build_server_message_command("hello all"),
            "sendtextmessage targetmode=3 msg=hello\\sall"
        );
    }

    #[test]
    fn parse_client_connection_info_and_lookup_helpers() {
        let row: HashMap<String, String> = [
            ("clid", "12"),
            ("connection_ping", "24.5"),
            ("connection_ping_deviation", "1.25"),
            ("connection_connected_time", "65000"),
            ("connection_idle_time", "4200"),
            ("connection_client_ip", "10.0.0.5"),
            ("connection_client_port", "51234"),
            ("connection_packets_sent_speech", "100"),
            ("connection_bytes_sent_speech", "12000"),
            ("connection_bandwidth_sent_last_second_speech", "1000"),
            ("connection_bandwidth_sent_last_minute_speech", "900"),
            ("connection_packets_received_control", "40"),
            ("connection_bytes_received_control", "4800"),
            ("connection_server2client_packetloss_speech", "0.01"),
            ("connection_server2client_packetloss_total", "0.02"),
            ("connection_client2server_packetloss_keepalive", "0.03"),
            ("connection_client2server_packetloss_total", "0.04"),
            ("connection_filetransfer_bandwidth_sent", "55"),
            ("connection_filetransfer_bandwidth_received", "66"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let info = parse_client_connection_info(&row);
        assert_eq!(info.id, 12);
        assert!((info.ping_ms - 24.5).abs() < 1e-9);
        assert!((info.ping_deviation_ms - 1.25).abs() < 1e-9);
        assert_eq!(info.connected_time_ms, 65_000);
        assert_eq!(info.idle_time_ms, 4_200);
        assert_eq!(info.ip.as_deref(), Some("10.0.0.5"));
        assert_eq!(info.port, Some(51234));
        assert_eq!(info.sent.speech.packets, 100);
        assert_eq!(info.sent.speech.bytes, 12_000);
        assert_eq!(info.sent.speech.bandwidth_last_second, 1_000);
        assert_eq!(info.sent.speech.bandwidth_last_minute, 900);
        assert_eq!(info.received.control.packets, 40);
        assert_eq!(info.received.control.bytes, 4_800);
        assert!((info.server_to_client_loss.speech - 0.01).abs() < 1e-9);
        assert!((info.server_to_client_loss.total - 0.02).abs() < 1e-9);
        assert!((info.client_to_server_loss.keepalive - 0.03).abs() < 1e-9);
        assert!((info.client_to_server_loss.total - 0.04).abs() < 1e-9);
        assert_eq!(info.file_transfer_bandwidth_sent, 55);
        assert_eq!(info.file_transfer_bandwidth_received, 66);

        let db_row = vec![HashMap::from([
            ("cldbid".to_string(), "42".to_string()),
            ("cluid".to_string(), "abc=".to_string()),
            ("name".to_string(), "Bob".to_string()),
        ])];
        assert_eq!(parse_client_dbid_row(&db_row, "abc=").unwrap(), 42);
        assert!(parse_client_dbid_row(&[], "abc=").is_err());
        assert_eq!(
            parse_client_database_name(&db_row, "clientgetnamefromuid").unwrap(),
            ClientDatabaseName {
                database_id: 42,
                name: "Bob".into(),
                uid: "abc=".into(),
            }
        );
        assert!(parse_client_database_name(&[], "clientgetnamefromdbid").is_err());
    }
}
