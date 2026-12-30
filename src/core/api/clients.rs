//! Client query, move, poke, update, edit, kick, chat-state, message, and lookup APIs
//! — mirrors `teamspeak-js/src/core/api/clients.ts`.

use std::collections::HashMap;

use crate::client::transport::PacketLoss;
use crate::client::view::parse_client;
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::{Error, ErrorCode, NoDataError};
use crate::core::helpers;
use crate::core::types::{
    ClientConnectionInfo, ClientDatabaseName, ClientEditProperties, ClientFindOptions, ClientInfo,
    ClientListOptions, ClientMatch, ClientTraffic, ClientTrafficByClass, ClientUidInfo,
    ClientUpdateProperties, ClientsKickOptions, ClientsMoveOptions, KickReason,
};

/// Single-client move options (`move_client`), mirroring JS `ClientMoveOptions`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientMoveOptions {
    /// Target channel plaintext password; encoded by the transport (`cpw`). `None` omits `cpw`; `Some("")` sends `cpw=`.
    pub password: Option<String>,
}

/// Single-client kick options (`kick_client`), mirroring JS `ClientKickOptions`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientKickOptions {
    /// Kick reason text (`reasonmsg`); omitted when `None` or empty.
    pub reason_message: Option<String>,
}

fn first_row<'a>(
    rows: &'a [HashMap<String, String>],
    command: &str,
    required_key: Option<&str>,
) -> Result<&'a HashMap<String, String>, Error> {
    let row = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new(command)))?;
    if let Some(key) = required_key
        && row.get(key).map(String::as_str).unwrap_or("").is_empty()
    {
        return Err(Error::NoData(NoDataError::new(command)));
    }
    Ok(row)
}

pub(crate) fn build_move_client_request(
    clid: i32,
    channel_id: u64,
    options: &ClientMoveOptions,
) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ClientMove)
        .param("clid", clid)
        .param("cid", channel_id)
        .with_passwords(["cpw"]);
    if let Some(pw) = options.password.as_deref() {
        req = req.param("cpw", pw);
    }
    req
}

/// Move a client to another channel (`clientmove`).
pub async fn move_client<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    channel_id: u64,
    options: &ClientMoveOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = build_move_client_request(clid, channel_id, options);
    client.send(req, command_options.cloned()).await?;
    Ok(())
}

pub(crate) fn build_move_clients_request(
    client_ids: &[i32],
    channel_id: u64,
    options: &ClientsMoveOptions,
) -> Option<CommandRequest> {
    if client_ids.is_empty() {
        return None;
    }
    let mut req = CommandRequest::named(CommandName::ClientMove)
        .flag("-continueonerror", options.continue_on_error)
        .param("cid", channel_id)
        .with_passwords(["cpw"]);
    if let Some(pw) = options.password.as_deref() {
        req = req.param("cpw", pw);
    }
    let rows: Vec<Vec<(String, ParamValue)>> = client_ids
        .iter()
        .map(|&clid| vec![("clid".into(), clid.into())])
        .collect();
    Some(req.with_rows(rows))
}

/// Move several clients to a channel (`clientmove`); an empty list returns `Ok(())` without sending.
pub async fn move_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    client_ids: &[i32],
    channel_id: u64,
    options: &ClientsMoveOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let Some(req) = build_move_clients_request(client_ids, channel_id, options) else {
        return Ok(());
    };
    client.send(req, command_options.cloned()).await?;
    Ok(())
}

/// Send a poke message to a client (`clientpoke`).
pub async fn poke_client<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    message: &str,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ClientPoke)
        .param("clid", clid)
        .param("msg", message);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Fetch raw `clientinfo` properties for a connected client (`clientinfo`).
pub async fn get_client_properties<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    options: Option<&CommandOptions>,
) -> Result<HashMap<String, String>, Error> {
    let req = CommandRequest::named(CommandName::ClientInfo).param("clid", clid);
    let rows = client.send(req, options.cloned()).await?;
    rows.into_iter()
        .next()
        .ok_or_else(|| Error::NoData(NoDataError::new("clientinfo")))
}

pub(crate) fn build_list_clients_request(options: ClientListOptions) -> CommandRequest {
    CommandRequest::named(CommandName::ClientList)
        .flag("-uid", options.uid)
        .flag("-away", options.away)
        .flag("-voice", options.voice)
        .flag("-groups", options.groups)
        .flag("-times", options.times)
        .flag("-info", options.info)
        .flag("-country", options.country)
        .flag("-ip", options.ip)
        .flag("-badges", options.badges)
        .flag("-icon", options.icon)
}

/// List online clients, with extra server fields controlled by [`ClientListOptions`], parsed by the shared `view::parse_client`.
pub async fn list_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    options: ClientListOptions,
    command_options: Option<&CommandOptions>,
) -> Result<Vec<ClientInfo>, Error> {
    let req = build_list_clients_request(options);
    let data = match client.send(req, command_options.cloned()).await {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data.iter().map(parse_client).collect())
}

pub(crate) fn build_find_clients_request(
    pattern: &str,
    options: ClientFindOptions,
) -> CommandRequest {
    CommandRequest::named(CommandName::ClientFind)
        .param("pattern", pattern)
        .flag("-cid", options.channel_id)
        .flag("-chuid", options.channel_uid)
}

/// Fuzzy-search online clients by nickname substring (`clientfind`); no match (512 / 1281) returns an empty list.
pub async fn find_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    pattern: &str,
    options: ClientFindOptions,
    command_options: Option<&CommandOptions>,
) -> Result<Vec<ClientMatch>, Error> {
    let req = build_find_clients_request(pattern, options);
    let data = match client.send(req, command_options.cloned()).await {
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
            id: i32::from(helpers::parse_js_u16(
                row.get("clid").map(String::as_str).unwrap_or(""),
            )),
            nickname: row.get("client_nickname").cloned().unwrap_or_default(),
            channel_id: row.get("cid").map(|v| helpers::parse_u64(v)),
            channel_uid: row.get("chuid").cloned(),
        })
        .collect())
}

/// Look up UID, nickname, and myTeamSpeak ID of an online client by `clid` (`clientgetuidfromclid`).
pub async fn get_client_uid_info_by_id<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    options: Option<&CommandOptions>,
) -> Result<ClientUidInfo, Error> {
    let req = CommandRequest::named(CommandName::ClientGetUIDFromCLID).param("clid", clid);
    let rows = client.send(req, options.cloned()).await?;
    let row = first_row(&rows, "clientgetuidfromclid", Some("cluid"))?;
    Ok(ClientUidInfo {
        client_id: i32::from(helpers::parse_js_u16(
            row.get("clid").map(String::as_str).unwrap_or(""),
        )),
        uid: row.get("cluid").cloned().unwrap_or_default(),
        nickname: row.get("nickname").cloned().unwrap_or_default(),
        mytsid: row.get("mytsid").cloned().unwrap_or_default(),
    })
}

/// Look up the UID of an online client by `clid` (`clientgetuidfromclid`).
pub async fn get_client_uid_by_id<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    options: Option<&CommandOptions>,
) -> Result<String, Error> {
    get_client_uid_info_by_id(client, clid, options)
        .await
        .map(|info| info.uid)
}

pub(crate) fn parse_client_dbid_row(rows: &[HashMap<String, String>]) -> Result<u64, Error> {
    let row = first_row(rows, "clientgetdbidfromuid", Some("cldbid"))?;
    Ok(helpers::parse_u64(
        row.get("cldbid").map(String::as_str).unwrap_or(""),
    ))
}

/// Look up a persistent database id by `uid` (`clientgetdbidfromuid`).
pub async fn get_client_dbid_by_uid<C: CommandExecutor + ?Sized>(
    client: &C,
    uid: &str,
    options: Option<&CommandOptions>,
) -> Result<u64, Error> {
    let req = CommandRequest::named(CommandName::ClientGetDBIDFromUID).param("cluid", uid);
    let rows = client.send(req, options.cloned()).await?;
    parse_client_dbid_row(&rows)
}

pub(crate) fn parse_client_database_name(
    rows: &[HashMap<String, String>],
    command: &str,
) -> Result<ClientDatabaseName, Error> {
    let row = first_row(rows, command, Some("cldbid"))?;
    Ok(ClientDatabaseName {
        database_id: helpers::parse_u64(row.get("cldbid").map(String::as_str).unwrap_or("")),
        name: row.get("name").cloned().unwrap_or_default(),
        uid: row.get("cluid").cloned().unwrap_or_default(),
    })
}

/// Look up nickname and UID in a database record by `cldbid` (`clientgetnamefromdbid`).
pub async fn get_client_name_by_dbid<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: u64,
    options: Option<&CommandOptions>,
) -> Result<ClientDatabaseName, Error> {
    let req =
        CommandRequest::named(CommandName::ClientGetNameFromDBID).param("cldbid", client_db_id);
    let rows = client.send(req, options.cloned()).await?;
    parse_client_database_name(&rows, "clientgetnamefromdbid")
}

/// Look up database id and nickname by `uid` (`clientgetnamefromuid`).
pub async fn get_client_name_by_uid<C: CommandExecutor + ?Sized>(
    client: &C,
    uid: &str,
    options: Option<&CommandOptions>,
) -> Result<ClientDatabaseName, Error> {
    let req = CommandRequest::named(CommandName::ClientGetNameFromUID).param("cluid", uid);
    let rows = client.send(req, options.cloned()).await?;
    parse_client_database_name(&rows, "clientgetnamefromuid")
}

/// Look up every online session (`clid` and nickname) for a UID across channels (`clientgetids`).
pub async fn get_client_ids<C: CommandExecutor + ?Sized>(
    client: &C,
    uid: &str,
    options: Option<&CommandOptions>,
) -> Result<Vec<ClientMatch>, Error> {
    let req = CommandRequest::named(CommandName::ClientGetIDs).param("cluid", uid);
    let data = match client.send(req, options.cloned()).await {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data
        .into_iter()
        .map(|row| ClientMatch {
            id: i32::from(helpers::parse_js_u16(
                row.get("clid").map(String::as_str).unwrap_or(""),
            )),
            nickname: row.get("name").cloned().unwrap_or_default(),
            channel_id: None,
            channel_uid: None,
        })
        .collect())
}

pub(crate) fn build_kick_client_request(
    clid: i32,
    reason: KickReason,
    options: &ClientKickOptions,
) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ClientKick)
        .param("clid", clid)
        .param("reasonid", reason as i32);
    if let Some(msg) = options.reason_message.as_deref().filter(|s| !s.is_empty()) {
        req = req.param("reasonmsg", msg);
    }
    req
}

/// Kick a client from the channel or server (`clientkick`).
///
/// `reason` controls whether the kick removes from channel (`KickReason::Channel`)
/// or from the entire server (`KickReason::Server`).
pub async fn kick_client<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    reason: KickReason,
    options: &ClientKickOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = build_kick_client_request(clid, reason, options);
    client.send(req, command_options.cloned()).await?;
    Ok(())
}

pub(crate) fn build_kick_clients_request(
    client_ids: &[i32],
    reason: KickReason,
    options: &ClientsKickOptions,
) -> Option<CommandRequest> {
    if client_ids.is_empty() {
        return None;
    }
    let mut req = CommandRequest::named(CommandName::ClientKick)
        .flag("-continueonerror", options.continue_on_error)
        .param("reasonid", reason as i32);
    if let Some(msg) = options.reason_message.as_deref().filter(|s| !s.is_empty()) {
        req = req.param("reasonmsg", msg);
    }
    let rows: Vec<Vec<(String, ParamValue)>> = client_ids
        .iter()
        .map(|&clid| vec![("clid".into(), clid.into())])
        .collect();
    Some(req.with_rows(rows))
}

/// Kick several clients (`clientkick`); an empty list returns `Ok(())` without sending.
pub async fn kick_clients<C: CommandExecutor + ?Sized>(
    client: &C,
    client_ids: &[i32],
    reason: KickReason,
    options: &ClientsKickOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let Some(req) = build_kick_clients_request(client_ids, reason, options) else {
        return Ok(());
    };
    client.send(req, command_options.cloned()).await?;
    Ok(())
}

pub(crate) fn build_update_client_request(props: &ClientUpdateProperties) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ClientUpdate);
    if let Some(ref v) = props.nickname {
        req = req.param("client_nickname", v.as_str());
    }
    if let Some(ref v) = props.nickname_phonetic {
        req = req.param("client_nickname_phonetic", v.as_str());
    }
    if let Some(b) = props.input_muted {
        req = req.param("client_input_muted", b);
    }
    if let Some(b) = props.output_muted {
        req = req.param("client_output_muted", b);
    }
    if let Some(b) = props.input_hardware {
        req = req.param("client_input_hardware", b);
    }
    if let Some(b) = props.output_hardware {
        req = req.param("client_output_hardware", b);
    }
    if let Some(b) = props.away {
        req = req.param("client_away", b);
    }
    if let Some(ref v) = props.away_message {
        req = req.param("client_away_message", v.as_str());
    }
    if let Some(b) = props.is_channel_commander {
        req = req.param("client_is_channel_commander", b);
    }
    if let Some(b) = props.is_recording {
        req = req.param("client_is_recording", b);
    }
    if let Some(b) = props.is_requesting_talk {
        req = req.param("client_talk_request", b);
    }
    if let Some(ref v) = props.talk_request_message {
        req = req.param("client_talk_request_msg", v.as_str());
    }
    if let Some(ref v) = props.avatar {
        req = req.param("client_flag_avatar", v.as_str());
    }
    if let Some(ref v) = props.badges {
        req = req.param("client_badges", v.as_str());
    }
    if let Some(ref v) = props.meta_data {
        req = req.param("client_meta_data", v.as_str());
    }
    req
}

/// Typed update of local state (`clientupdate`); only `Some(...)` fields are sent, and `Some("")` clears.
pub async fn update_client<C: CommandExecutor + ?Sized>(
    client: &C,
    properties: &ClientUpdateProperties,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = build_update_client_request(properties);
    client.send(req, options.cloned()).await?;
    Ok(())
}

pub(crate) fn build_edit_client_request(clid: i32, props: &ClientEditProperties) -> CommandRequest {
    let mut req = CommandRequest::named(CommandName::ClientEdit).param("clid", clid);
    if let Some(ref v) = props.description {
        req = req.param("client_description", v.as_str());
    }
    if let Some(b) = props.is_talker {
        req = req.param("client_is_talker", b);
    }
    req
}

/// Edit editable properties of another client (`clientedit`).
pub async fn edit_client<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    properties: &ClientEditProperties,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = build_edit_client_request(clid, properties);
    client.send(req, options.cloned()).await?;
    Ok(())
}

fn read_client_traffic(row: &HashMap<String, String>, direction: &str) -> ClientTrafficByClass {
    let class = |c: &str| {
        let u64_val = |key: String| {
            row.get(&key)
                .map(|s| helpers::parse_js_u64_num(s))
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
    let f64_val = |key: String| {
        row.get(&key)
            .map(|s| helpers::parse_js_num(s))
            .unwrap_or(0.0)
    };
    PacketLoss {
        speech: f64_val(format!("connection_{way}_packetloss_speech")),
        keepalive: f64_val(format!("connection_{way}_packetloss_keepalive")),
        control: f64_val(format!("connection_{way}_packetloss_control")),
        total: f64_val(format!("connection_{way}_packetloss_total")),
    }
}

pub(crate) fn parse_client_connection_info(row: &HashMap<String, String>) -> ClientConnectionInfo {
    let u64_field = |key: &str| {
        row.get(key)
            .map(|s| helpers::parse_js_u64_num(s))
            .unwrap_or(0)
    };
    let f64_field = |key: &str| {
        row.get(key)
            .map(|s| helpers::parse_js_num(s))
            .unwrap_or(0.0)
    };
    ClientConnectionInfo {
        id: i32::from(helpers::parse_js_u16(
            row.get("clid").map(String::as_str).unwrap_or(""),
        )),
        ping_ms: f64_field("connection_ping"),
        ping_deviation_ms: f64_field("connection_ping_deviation"),
        connected_time_ms: u64_field("connection_connected_time"),
        idle_time_ms: u64_field("connection_idle_time"),
        ip: row.get("connection_client_ip").cloned(),
        port: row
            .get("connection_client_port")
            .map(|s| helpers::parse_js_int(s)),
        sent: read_client_traffic(row, "sent"),
        received: read_client_traffic(row, "received"),
        server_to_client_loss: read_packet_loss(row, "server2client"),
        client_to_server_loss: read_packet_loss(row, "client2server"),
        file_transfer_bandwidth_sent: u64_field("connection_filetransfer_bandwidth_sent"),
        file_transfer_bandwidth_received: u64_field("connection_filetransfer_bandwidth_received"),
    }
}

/// Query connection statistics for a client (`getconnectioninfo clid=...` -> `notifyconnectioninfo`).
pub async fn get_client_connection_info<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    options: Option<&CommandOptions>,
) -> Result<ClientConnectionInfo, Error> {
    let req = CommandRequest::named(CommandName::GetConnectionInfo).param("clid", clid);
    let rows = client.send(req, options.cloned()).await?;
    let row = first_row(&rows, "getconnectioninfo", None)?;
    Ok(parse_client_connection_info(row))
}

/// Tell a peer this client is typing a private message (`clientchatcomposing`).
pub async fn send_chat_composing<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ClientChatComposing).param("clid", clid);
    client.send(req, options.cloned()).await?;
    Ok(())
}

/// Tell a peer this client closed the private chat window (`clientchatclosed`).
pub async fn close_private_chat<C: CommandExecutor + ?Sized>(
    client: &C,
    clid: i32,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::ClientChatClosed).param("clid", clid);
    client.send(req, options.cloned()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::command::encode_request;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    type MockReply = Result<Vec<HashMap<String, String>>, Error>;

    struct FakeExec {
        lines: Mutex<Vec<String>>,
        requests: Mutex<Vec<CommandRequest>>,
        options: Mutex<Vec<Option<CommandOptions>>>,
        responses: Mutex<VecDeque<MockReply>>,
    }

    impl FakeExec {
        fn with_responses(
            responses: impl IntoIterator<Item = Result<Vec<HashMap<String, String>>, Error>>,
        ) -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                requests: Mutex::new(Vec::new()),
                options: Mutex::new(Vec::new()),
                responses: Mutex::new(responses.into_iter().collect()),
            }
        }

        fn ok_empty() -> Self {
            Self::with_responses([])
        }

        fn lines(&self) -> Vec<String> {
            self.lines.lock().expect("lines lock").clone()
        }

        fn last_line(&self) -> String {
            self.lines
                .lock()
                .expect("lines lock")
                .last()
                .cloned()
                .expect("at least one command sent")
        }

        fn last_request(&self) -> CommandRequest {
            self.requests
                .lock()
                .expect("requests lock")
                .last()
                .cloned()
                .expect("at least one request sent")
        }

        fn last_options(&self) -> Option<CommandOptions> {
            self.options
                .lock()
                .expect("options lock")
                .last()
                .cloned()
                .expect("at least one call recorded")
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, helpers::hash_password)?;
            self.lines.lock().expect("lines lock").push(line);
            self.requests.lock().expect("requests lock").push(request);
            self.options.lock().expect("options lock").push(options);
            self.responses
                .lock()
                .expect("responses lock")
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn server_error(code: ErrorCode) -> Error {
        Error::ServerError {
            code: code.code(),
            server_message: "refused".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    #[tokio::test]
    async fn list_clients_and_find_clients_encode_flags_and_handle_empty_errors() {
        let exec = FakeExec::ok_empty();
        list_clients(&exec, ClientListOptions::default(), None)
            .await
            .expect("default list_clients");
        assert_eq!(exec.last_line(), "clientlist -uid");

        list_clients(
            &exec,
            ClientListOptions {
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
            },
            None,
        )
        .await
        .expect("all flags list_clients");
        assert_eq!(
            exec.last_line(),
            "clientlist -uid -away -voice -groups -times -info -country -ip -badges -icon"
        );

        list_clients(
            &exec,
            ClientListOptions {
                uid: false,
                ..ClientListOptions::default()
            },
            None,
        )
        .await
        .expect("no flags list_clients");
        assert_eq!(exec.last_line(), "clientlist");

        let empty_list = FakeExec::with_responses([
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
            Err(server_error(ErrorCode::ClientInvalidID)),
        ]);
        assert!(
            list_clients(&empty_list, ClientListOptions::default(), None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );
        assert!(
            list_clients(&empty_list, ClientListOptions::default(), None)
                .await
                .is_err()
        );

        let find_exec = FakeExec::with_responses([
            Ok(vec![row(&[
                ("clid", "7"),
                ("client_nickname", "Bob Ross"),
                ("cid", "3"),
                ("chuid", "ch-uid"),
            ])]),
            Err(server_error(ErrorCode::ClientInvalidID)),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
            Err(server_error(ErrorCode::PermissionsClientInsufficient)),
        ]);
        let found = find_clients(
            &find_exec,
            "Bob Ross",
            ClientFindOptions {
                channel_id: true,
                channel_uid: true,
            },
            None,
        )
        .await
        .expect("find_clients");
        assert_eq!(
            find_exec.last_line(),
            "clientfind pattern=Bob\\sRoss -cid -chuid"
        );
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, 7);
        assert_eq!(found[0].channel_id, Some(3));
        assert_eq!(found[0].channel_uid.as_deref(), Some("ch-uid"));
        assert!(
            find_clients(&find_exec, "x", ClientFindOptions::default(), None)
                .await
                .expect("512 -> empty")
                .is_empty()
        );
        assert!(
            find_clients(&find_exec, "x", ClientFindOptions::default(), None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );
        assert!(
            find_clients(&find_exec, "x", ClientFindOptions::default(), None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn move_client_and_move_clients_handle_none_empty_and_non_empty_passwords() {
        let exec = FakeExec::ok_empty();

        // None omits cpw.
        move_client(&exec, 7, 42, &ClientMoveOptions::default(), None)
            .await
            .expect("move_client open channel");
        assert_eq!(exec.last_line(), "clientmove clid=7 cid=42");
        assert_eq!(exec.last_request().passwords, vec!["cpw"]);

        // Some("") sends cpw= verbatim.
        move_client(
            &exec,
            7,
            42,
            &ClientMoveOptions {
                password: Some(String::new()),
            },
            None,
        )
        .await
        .expect("move_client empty password");
        assert_eq!(exec.last_line(), "clientmove clid=7 cid=42 cpw=");

        // Some("secret") is marked in passwords and encoded by the executor.
        move_client(
            &exec,
            7,
            42,
            &ClientMoveOptions {
                password: Some("secret".into()),
            },
            None,
        )
        .await
        .expect("move_client secret");
        assert_eq!(
            exec.last_line(),
            "clientmove clid=7 cid=42 cpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        );

        // Batch move_clients: empty client_ids sends nothing.
        let batch_exec = FakeExec::ok_empty();
        move_clients(&batch_exec, &[], 3, &ClientsMoveOptions::default(), None)
            .await
            .expect("empty move_clients");
        assert!(batch_exec.lines().is_empty());

        // Batch move_clients with password: None omits cpw.
        move_clients(
            &batch_exec,
            &[5, 6, 7],
            3,
            &ClientsMoveOptions::default(),
            None,
        )
        .await
        .expect("move_clients no password");
        assert_eq!(
            batch_exec.last_line(),
            "clientmove cid=3 clid=5|clid=6|clid=7"
        );

        // Batch move_clients with password: Some("") sends cpw= (matches JS clients.ts).
        move_clients(
            &batch_exec,
            &[5, 6],
            3,
            &ClientsMoveOptions {
                password: Some(String::new()),
                continue_on_error: false,
            },
            None,
        )
        .await
        .expect("move_clients empty password");
        assert_eq!(
            batch_exec.last_line(),
            "clientmove cid=3 cpw= clid=5|clid=6"
        );
        assert_eq!(batch_exec.last_request().passwords, vec!["cpw"]);

        // Batch move_clients with non-empty password and -continueonerror.
        let cmd_opts = CommandOptions {
            timeout_ms: Some(1234),
            ..CommandOptions::default()
        };
        move_clients(
            &batch_exec,
            &[5, 6],
            3,
            &ClientsMoveOptions {
                password: Some("secret".into()),
                continue_on_error: true,
            },
            Some(&cmd_opts),
        )
        .await
        .expect("move_clients with password and continue_on_error");
        assert_eq!(
            batch_exec.last_line(),
            "clientmove -continueonerror cid=3 cpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ= clid=5|clid=6"
        );
        assert_eq!(
            batch_exec.last_options().and_then(|o| o.timeout_ms),
            Some(1234)
        );
    }

    #[tokio::test]
    async fn kick_poke_update_edit_chat_state_and_messages_encode_wire_format() {
        let exec = FakeExec::ok_empty();

        kick_client(
            &exec,
            4,
            KickReason::Server,
            &ClientKickOptions {
                reason_message: Some("bye".into()),
            },
            None,
        )
        .await
        .expect("kick_client with message");
        assert_eq!(
            exec.last_line(),
            "clientkick clid=4 reasonid=5 reasonmsg=bye"
        );

        kick_client(
            &exec,
            4,
            KickReason::Channel,
            &ClientKickOptions {
                reason_message: Some(String::new()),
            },
            None,
        )
        .await
        .expect("kick_client empty message omits reasonmsg");
        assert_eq!(exec.last_line(), "clientkick clid=4 reasonid=4");

        let before = exec.lines().len();
        kick_clients(
            &exec,
            &[],
            KickReason::Channel,
            &ClientsKickOptions::default(),
            None,
        )
        .await
        .expect("empty kick_clients sends nothing");
        assert_eq!(exec.lines().len(), before);

        kick_clients(
            &exec,
            &[5, 6, 7],
            KickReason::Channel,
            &ClientsKickOptions {
                reason_message: Some("bye now".into()),
                continue_on_error: false,
            },
            None,
        )
        .await
        .expect("kick_clients with reason");
        assert_eq!(
            exec.last_line(),
            "clientkick reasonid=4 reasonmsg=bye\\snow clid=5|clid=6|clid=7"
        );

        kick_clients(
            &exec,
            &[5, 6, 7],
            KickReason::Server,
            &ClientsKickOptions {
                reason_message: Some(String::new()),
                continue_on_error: true,
            },
            None,
        )
        .await
        .expect("kick_clients continue_on_error");
        assert_eq!(
            exec.last_line(),
            "clientkick -continueonerror reasonid=5 clid=5|clid=6|clid=7"
        );

        poke_client(&exec, 3, "a b|c\\d", None)
            .await
            .expect("poke_client");
        assert_eq!(exec.last_line(), "clientpoke clid=3 msg=a\\sb\\pc\\\\d");

        let update = ClientUpdateProperties {
            nickname: Some("Alice Bot".into()),
            nickname_phonetic: Some("al-iss".into()),
            input_muted: Some(false),
            away: Some(true),
            away_message: Some(String::new()),
            is_channel_commander: Some(true),
            badges: Some("overwolf=0".into()),
            meta_data: Some("k=v".into()),
            ..ClientUpdateProperties::default()
        };
        update_client(&exec, &update, None)
            .await
            .expect("update_client");
        assert_eq!(
            exec.last_line(),
            "clientupdate client_nickname=Alice\\sBot client_nickname_phonetic=al-iss client_input_muted=0 client_away=1 client_away_message= client_is_channel_commander=1 client_badges=overwolf=0 client_meta_data=k=v"
        );

        edit_client(
            &exec,
            9,
            &ClientEditProperties {
                description: Some("VIP".into()),
                is_talker: Some(false),
            },
            None,
        )
        .await
        .expect("edit_client");
        assert_eq!(
            exec.last_line(),
            "clientedit clid=9 client_description=VIP client_is_talker=0"
        );

        send_chat_composing(&exec, 7, None)
            .await
            .expect("send_chat_composing");
        assert_eq!(exec.last_line(), "clientchatcomposing clid=7");

        close_private_chat(&exec, 7, None)
            .await
            .expect("close_private_chat");
        assert_eq!(exec.last_line(), "clientchatclosed clid=7");
    }

    #[tokio::test]
    async fn get_client_properties_reads_first_row_or_returns_no_data() {
        let exec = FakeExec::with_responses([
            Ok(vec![
                row(&[("client_nickname", "Alice"), ("client_version", "3.6")]),
                row(&[("client_nickname", "Second")]),
            ]),
            Ok(Vec::new()),
        ]);
        let props = get_client_properties(&exec, 12, None)
            .await
            .expect("get_client_properties");
        assert_eq!(exec.last_line(), "clientinfo clid=12");
        assert_eq!(
            props.get("client_nickname").map(String::as_str),
            Some("Alice")
        );

        let err = get_client_properties(&exec, 12, None)
            .await
            .expect_err("empty clientinfo must fail with NoData");
        assert!(matches!(err, Error::NoData(_)));
    }

    #[tokio::test]
    async fn lookup_apis_strictly_inspect_first_row_only() {
        // When row 0 lacks the required key (or has an empty string), even if row 1
        // contains a valid value, firstRow must reject with NoData.
        let bad_first_uid = vec![
            row(&[("unrelated", "1")]),
            row(&[("clid", "7"), ("cluid", "later-uid="), ("nickname", "Bob")]),
        ];
        let empty_first_uid = vec![
            row(&[("clid", "7"), ("cluid", "")]),
            row(&[("clid", "7"), ("cluid", "later-uid=")]),
        ];
        let good_uid = vec![row(&[
            ("clid", "7"),
            ("cluid", "first-uid="),
            ("nickname", "Alice"),
            ("mytsid", "mts"),
        ])];

        let exec = FakeExec::with_responses([
            Ok(bad_first_uid.clone()),
            Ok(empty_first_uid),
            Ok(bad_first_uid),
            Ok(good_uid.clone()),
            Ok(good_uid),
        ]);
        assert!(matches!(
            get_client_uid_info_by_id(&exec, 7, None).await,
            Err(Error::NoData(_))
        ));
        assert!(matches!(
            get_client_uid_info_by_id(&exec, 7, None).await,
            Err(Error::NoData(_))
        ));
        assert!(matches!(
            get_client_uid_by_id(&exec, 7, None).await,
            Err(Error::NoData(_))
        ));
        let info = get_client_uid_info_by_id(&exec, 7, None)
            .await
            .expect("valid uid info");
        assert_eq!(exec.last_line(), "clientgetuidfromclid clid=7");
        assert_eq!(
            info,
            ClientUidInfo {
                client_id: 7,
                uid: "first-uid=".into(),
                nickname: "Alice".into(),
                mytsid: "mts".into(),
            }
        );
        assert_eq!(
            get_client_uid_by_id(&exec, 7, None)
                .await
                .expect("valid uid"),
            "first-uid="
        );

        let bad_first_dbid = vec![
            row(&[("unrelated", "1")]),
            row(&[("cldbid", "42"), ("cluid", "abc="), ("name", "Bob")]),
        ];
        let empty_first_dbid = vec![
            row(&[("cldbid", ""), ("name", "Empty")]),
            row(&[("cldbid", "42"), ("name", "Later")]),
        ];
        let good_dbid = vec![row(&[("cldbid", "42"), ("cluid", "abc="), ("name", "Bob")])];

        let db_exec = FakeExec::with_responses([
            Ok(bad_first_dbid.clone()),
            Ok(empty_first_dbid.clone()),
            Ok(good_dbid.clone()),
            Ok(bad_first_dbid.clone()),
            Ok(good_dbid.clone()),
            Ok(empty_first_dbid),
            Ok(good_dbid),
        ]);
        assert!(matches!(
            get_client_dbid_by_uid(&db_exec, "abc=", None).await,
            Err(Error::NoData(_))
        ));
        assert!(matches!(
            get_client_dbid_by_uid(&db_exec, "abc=", None).await,
            Err(Error::NoData(_))
        ));
        assert_eq!(
            get_client_dbid_by_uid(&db_exec, "abc=", None)
                .await
                .expect("valid dbid"),
            42
        );
        assert_eq!(db_exec.last_line(), "clientgetdbidfromuid cluid=abc=");

        assert!(matches!(
            get_client_name_by_dbid(&db_exec, 42, None).await,
            Err(Error::NoData(_))
        ));
        assert_eq!(
            get_client_name_by_dbid(&db_exec, 42, None)
                .await
                .expect("valid name by dbid"),
            ClientDatabaseName {
                database_id: 42,
                name: "Bob".into(),
                uid: "abc=".into(),
            }
        );
        assert_eq!(db_exec.last_line(), "clientgetnamefromdbid cldbid=42");

        assert!(matches!(
            get_client_name_by_uid(&db_exec, "abc=", None).await,
            Err(Error::NoData(_))
        ));
        assert_eq!(
            get_client_name_by_uid(&db_exec, "abc=", None)
                .await
                .expect("valid name by uid"),
            ClientDatabaseName {
                database_id: 42,
                name: "Bob".into(),
                uid: "abc=".into(),
            }
        );
        assert_eq!(db_exec.last_line(), "clientgetnamefromuid cluid=abc=");
    }

    #[tokio::test]
    async fn get_client_ids_returns_matches_and_handles_1281() {
        let exec = FakeExec::with_responses([
            Ok(vec![
                row(&[("cluid", "u="), ("clid", "4"), ("name", "alice")]),
                row(&[("cluid", "u="), ("clid", "9"), ("name", "alice2")]),
            ]),
            Err(server_error(ErrorCode::DatabaseEmptyResult)),
        ]);
        let matches = get_client_ids(&exec, "u=", None)
            .await
            .expect("get_client_ids");
        assert_eq!(exec.last_line(), "clientgetids cluid=u=");
        assert_eq!(matches.len(), 2);
        assert_eq!(matches[0].id, 4);
        assert_eq!(matches[0].nickname, "alice");
        assert_eq!(matches[1].id, 9);
        assert_eq!(matches[1].nickname, "alice2");

        assert!(
            get_client_ids(&exec, "none", None)
                .await
                .expect("1281 -> empty")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn get_client_connection_info_parses_stats_and_non_truncating_port() {
        let full = row(&[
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
        ]);
        let large_port = row(&[("clid", "5"), ("connection_client_port", "70000")]);
        let negative_port = row(&[("clid", "5"), ("connection_client_port", "-1")]);
        let malformed_port = row(&[("clid", "5"), ("connection_client_port", "9000abc")]);
        let empty_port = row(&[("clid", "5"), ("connection_client_port", "")]);
        let absent_port = row(&[("clid", "5")]);

        let exec = FakeExec::with_responses([
            Ok(vec![full]),
            Ok(vec![large_port]),
            Ok(vec![negative_port]),
            Ok(vec![malformed_port]),
            Ok(vec![empty_port]),
            Ok(vec![absent_port]),
            Ok(Vec::new()),
        ]);

        let info = get_client_connection_info(&exec, 12, None)
            .await
            .expect("full connection info");
        assert_eq!(exec.last_line(), "getconnectioninfo clid=12");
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

        // Values above 65535 and negative values follow JS `num(...)` (no parse_u16 -> 0 truncation).
        let over_u16 = get_client_connection_info(&exec, 5, None)
            .await
            .expect("over u16 port");
        assert_eq!(over_u16.port, Some(70_000));

        let negative = get_client_connection_info(&exec, 5, None)
            .await
            .expect("negative port");
        assert_eq!(negative.port, Some(-1));

        // Non-numeric and empty strings resolve to 0 matching JS Number() -> NaN -> 0.
        let malformed = get_client_connection_info(&exec, 5, None)
            .await
            .expect("malformed port");
        assert_eq!(malformed.port, Some(0));

        let empty = get_client_connection_info(&exec, 5, None)
            .await
            .expect("empty port");
        assert_eq!(empty.port, Some(0));

        // Absent ip and port stay None.
        let absent = get_client_connection_info(&exec, 5, None)
            .await
            .expect("absent ip and port");
        assert_eq!(absent.ip, None);
        assert_eq!(absent.port, None);

        // Empty response returns NoData.
        assert!(matches!(
            get_client_connection_info(&exec, 5, None).await,
            Err(Error::NoData(_))
        ));
    }
}
